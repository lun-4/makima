use crate::BUNDLE;
use clap::Parser;
use makima_domain::id::MakimaId;
use makima_lua::orchestration::AgentOrchestration;
use makima_lua::test_support::{EventHandleTestExt, PluginHostTestExt, poll_until};

use super::*;
use makima_agent::BUDGET_SPENT;
use makima_agent::MovedBy;
use makima_agent::TurnOutcome;
use makima_agent::actor::{ActorCheckpoint, ActorLifecycle, ActorStatus, AgentActorHandle};
use makima_agent::actor::{ConfigChange, ConfigPatch};
use makima_agent::agent::PromptSlotSource;
use makima_agent::manager::{AgentResidency, GraphLifecycle};
use makima_agent::memory::LONG_SESSION_BYTES;
use makima_agent::prompt::{ResolvedSlots, TextId};
use makima_agent::session::coordinator::{SessionCheckpoint, SessionCheckpointKind};
use makima_agent::session::options::{
    MODEL_OPTION_ID, SessionOptionCategory, SessionOptionDefinition, SessionOptionOwner,
    SessionOptionValue,
};
use makima_agent::state::{StateError, StateRevision, StateScope, StateSlotSpec};
use makima_agent::test_util::{GateCall, GateStore, HANG_GUARD, TINY_PNG};
use makima_agent::tools::{ToolAudience, ToolRegistry, local_tool};
use makima_agent::{AgentConfig, PermissionsConfig};
use makima_agent::{
    AgentError, AgentId, AgentRef, ModeDef, ModeRegistry, SubagentInfo, ToolStartEvent,
    TurnCompleteEvent,
};
use makima_agent::{AgentInput, SubmitWhen, TurnAdmissionOptions, TurnOrigin, TurnProvenance};
use makima_commands::{CommandError, CommandFuture, TargetCapabilities, TargetCapability};
use makima_config::{ProjectConfig, SessionDefaults, ToolKey};
use makima_domain::ModelPolicy;
use makima_domain::StoredThinking;
use makima_domain::conversation::{ConversationRelation, ConversationState};
use makima_lua::{PluginHost, orchestration::OrchestrationServices};
use makima_providers::login::{AuthState, AuthStatus, InteractionService};
use makima_providers::model::FastSupport;
use makima_providers::provider::{BoxFuture, Provider};
use makima_providers::test_util::{FakeAuth, unchecked_registry};
use makima_providers::{AUTH_FAILED_MESSAGE, ModelTiers, ProviderRegistry};
use makima_providers::{
    ContentBlock, Invocation, ModelInfo, ModelSettings, PreparedProvider, ProviderBackend,
    ProviderEvent, RegisteredProvider, RequestDelivery, Role, StreamResponse,
};
use makima_providers::{Model, StopReason};
use makima_storage::checkpoint::{CheckpointWriter, ClaimingWriter};
use makima_storage::session_state::ParentLink;
use makima_storage::session_state::{
    StateChange, StoredAgentConfig, StoredAgentLifecycle, StoredAgentRecord, StoredCall,
    StoredCallOp, StoredOptions, StoredStateRecord, StoredTurnOrigin,
};
use makima_storage::sessions::{HistorySnapshot, Prefs, SessionMeta, StoredEffect, StoredRule};
use makima_storage::store::{CwdKey, NewSession, RecordIn, StoreError, StoredRecord};
use std::collections::BTreeMap;
use std::iter::from_fn;
use std::path::PathBuf;
use std::sync::atomic::AtomicUsize;
use std::time::Instant;
use test_case::test_case;

const TURN_COST: f64 = 0.25;
const SPENDING_CAP: f64 = 2.0;
const COMPACTION_COST: f64 = 0.5;
const SDK_UNAUTHORIZED_STATUS: u16 = 401;
const PROVIDER_GONE: &str = "provider gone";
const SDK_AUTH_RESULT_TIMEOUT: &str = "SDK did not report a result after HTTP 401";
const SDK_ERROR_RESULT_SUBTYPE: &str = "error_during_execution";
const SDK_NESTED_TOOL: &str = "sdk_nested_task";
const PROMPTS_PLUGIN: &str = "prompts";
const PROMPTS_PLUGIN_SRC: &str = include_str!("../../plugins/prompts/init.lua");
const SDK_PARENT_TOOL_USE: &str = "sdk_parent_tool_use";
const SDK_NESTED_RESPONSE_USAGE: TokenUsage = TokenUsage {
    input: 11,
    output: 7,
    cache_creation: 3,
    cache_read: 5,
};
const CONTINUE_ALL_AGENTS_ENV: &str = "MAKIMA_CONTINUE_ALL_AGENTS";
const CONTINUATION_OFF: &str = "0";
const SDK_ROOT_PROMPT: &str = "sdk root request";
const SDK_CHILD_PROMPT: &str = "sdk child request";
const SDK_COMMAND_DONE: &str = "sdk command done";
const SDK_CONTEXT_MANIFEST: &str = "makima/context-manifest";
const SDK_GRANDCHILD_PROMPT: &str = "sdk grandchild request";
const SDK_ROOT_RESPONSE: &str = "sdk root response";
const SDK_CHILD_RESPONSE: &str = "sdk child response";
const SDK_GRANDCHILD_RESPONSE: &str = "sdk grandchild response";
const SDK_SETTLEMENT_TIMEOUT: &str = "SDK managed turn did not settle";
const RESET_INITIALIZATION_TIMEOUT: &str = "SDK reset session initialization did not settle";
const RESET_DISPATCH_TIMEOUT: &str = "SDK reset or queued command dispatch did not settle";
const SDK_GATED_REPLY: &str = "released reply";
const BACKGROUND_TOOL: &str = "sdk_background";
const BACKGROUND_OUTPUT: &str = "output of the background call";
const CHECKPOINT_FAILED: &str = "checkpoint failed";

const REJECTED_ATTACHMENT: &str = "command rejected attachment";
const STARTUP_MODEL: &str = "anthropic/claude-sonnet-4-20250514";
const UNSTARTED_ROOT: &str = "root never starts";
const TARGET_MODEL: &str = "openai/gpt-5";
const SDK_DISCOVERED_MODEL: &str = "sdk-discovered/model";
const SDK_LATE_MODEL: &str = "sdk-discovered-late/model";
const RESTORED_MODEL: &str = "anthropic/claude-opus-4-6";
const RESET_PROVIDER: &str = "sdk-reset";
const RESET_MODEL: &str = "sdk-reset/offline";
const RESET_RESTORED_MODEL: &str = "sdk-reset/restored";
const RESET_STATE_KEY: &str = "sdk/reset-state";
const RESET_STATE_VALUE: &str = "previous session state";
const RESET_TOOL: &str = "sdk_reset_active_tool";
const RESET_REJECTED: &str = "active reset rejected";
const LEGACY_PLAN_FILE: &str = "legacy-sdk-plan.md";
const LEGACY_PLAN_CONTENT: &str = "preserved legacy SDK plan";
const UNSUPPORTED_SUBTYPE_ERROR: &str = "unsupported: future";
const INVALID_PERMISSION_MODE_ERROR: &str = "invalid permission mode: bogus";
const INVALID_MODEL_ERROR: &str = "invalid model";
const LEGACY_LOG_VERSION: u32 = 2;

/// Holds the first journal write carrying `response` until the test releases it.
fn terminal_sync_gate(
    response: &'static str,
    gate: (Sender<()>, Receiver<()>),
) -> impl FnMut(GateCall<'_>) -> Result<(), StoreError> + Send + 'static {
    let mut gate = Some(gate);
    move |call| {
        if let GateCall::Append(records) = call
            && records
                .iter()
                .any(|record| record.payload.contains(response))
            && let Some((entered, release)) = gate.take()
        {
            entered
                .send(())
                .map_err(|error| StoreError::Io(error.to_string()))?;
            release
                .recv()
                .map_err(|error| StoreError::Io(error.to_string()))?;
        }
        Ok(())
    }
}

fn stored_journal(storage: &StateDir, id: MakimaId) -> Result<Vec<StoredRecord>, StoreError> {
    storage.store()?.load_all(&id.to_string())
}

/// Replaces the stored journal of `session` with `records`, as a journal
/// written at `log_version`.
fn replace_stored_journal(
    storage: &StateDir,
    session: &StoredSession,
    log_version: u32,
    records: &[Value],
) {
    let store = storage.store().unwrap();
    let id = session.id.to_string();
    store.delete_session(&id, None).unwrap();
    let lease = store.claim(&id, std::process::id(), None).unwrap().unwrap();
    let head = NewSession {
        id,
        cwd: CwdKey::new(&session.cwd),
        parent_id: session.parent().map(|parent| parent.session.to_string()),
        model: serde_json::to_string(&session.model).unwrap(),
        log_version,
        created_at: session.created_at,
    };
    let records = records
        .iter()
        .map(|record| RecordIn {
            kind: record["t"].as_str().unwrap().to_owned(),
            payload: record.to_string(),
        })
        .collect();
    store.publish_session(&lease, head, 0, records).unwrap();
    store.release(&lease).unwrap();
}

fn reset_sdk_params(cwd: PathBuf) -> HeadlessParams {
    use clap::Parser;
    HeadlessParams {
        cli: Cli::parse_from(["makima"]),
        cwd: cwd.clone(),
        model: Model::from_id(model_id(RESET_MODEL)),
        explicit_model: false,
        config: Default::default(),
        permissions_config: Default::default(),
        timeouts: Default::default(),
        prompt_slots: Default::default(),
        defaults: Default::default(),
        model_policy: Arc::default(),
        providers: makima_lua::test_support::offline_registry(RESET_PROVIDER, Arc::default()),
        plugin_rules: Arc::default(),
        project_config: ProjectConfig::for_project(&cwd),
        inherit_mcp: false,
        commands: Vec::new(),
        command_registry: CommandRegistry::new(),
        session_options: Default::default(),
        lua_handle: makima_lua::EventHandle::disconnected_for_test(),
        elsewhere: None,
        stop: StopRequest::default(),
    }
}

#[test_case("default", PermissionMode::Default ; "default")]
#[test_case("acceptEdits", PermissionMode::AcceptEdits ; "accept_edits")]
#[test_case("plan", PermissionMode::Plan ; "plan")]
#[test_case("bypassPermissions", PermissionMode::BypassPermissions ; "bypass_permissions")]
fn permission_mode_wire_string_round_trips(wire: &str, mode: PermissionMode) {
    assert_eq!(PermissionMode::parse(wire), Some(mode));
    assert_eq!(mode.as_str(), wire);
}

#[test]
fn unknown_permission_mode_wire_string_is_rejected() {
    assert_eq!(PermissionMode::parse("bogus"), None);
}

#[test]
fn sdk_responses_and_cancels_route_to_distinct_asks() {
    const ROOT_REQUEST: &str = "root_request";
    const CHILD_REQUEST: &str = "child_request";
    let directory = tempfile::tempdir().unwrap();
    let cwd = directory.path().to_path_buf();
    let (out_tx, _out_rx) = flume::unbounded();
    let session = SdkSession::new(
        reset_sdk_params(cwd.clone()),
        StateDir::from_path(cwd),
        out_tx,
    )
    .unwrap();
    let runtime = session.current();
    let root = runtime.handle.answers.register(runtime.root.target.id());
    let child = runtime.handle.answers.register(AgentId::generate());
    runtime.shared.lock_unpoisoned().pending.extend([
        (ROOT_REQUEST.into(), root.key()),
        (CHILD_REQUEST.into(), child.key()),
    ]);
    let (user_tx, _user_rx) = flume::unbounded();
    let send = |message| {
        assert!(
            handle_sdk_message(&session, &user_tx, serde_json::from_value(message).unwrap())
                .unwrap()
        );
    };
    send(serde_json::json!({
        "type": "control_cancel_request",
        "request_id": CHILD_REQUEST,
    }));
    assert_eq!(child.try_recv().unwrap(), PermissionAnswer::Deny.encode());
    assert!(root.is_empty());
    send(serde_json::json!({
        "type": "control_response",
        "response": {"request_id": CHILD_REQUEST, "behavior": "allow"},
    }));
    assert!(root.is_empty());
    send(serde_json::json!({
        "type": "control_response",
        "response": {"request_id": ROOT_REQUEST, "behavior": "allow"},
    }));
    assert_eq!(
        root.try_recv().unwrap(),
        PermissionAnswer::AllowOnce.encode()
    );
    assert!(runtime.shared.lock_unpoisoned().pending.is_empty());
    smol::block_on(runtime.close()).unwrap();
}

#[test_case(StateScope::Session, false; "fresh_session_scope")]
#[test_case(StateScope::Agent, false; "fresh_root_scope")]
#[test_case(StateScope::Session, true; "failed_preparation_keeps_session_scope")]
#[test_case(StateScope::Agent, true; "failed_preparation_keeps_root_scope")]
fn protocol_reset_replaces_runtime_without_destroying_previous_state(
    scope: StateScope,
    fail: bool,
) {
    use clap::Parser;
    use makima_storage::plans::PLANS_DIR;

    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(directory.path().to_path_buf());
        let (out_tx, out_rx) = flume::unbounded();
        let session = futures_lite::future::or(
            smol::unblock({
                let storage = storage.clone();
                let cwd = directory.path().to_path_buf();
                move || {
                    let mut params = reset_sdk_params(cwd);
                    params.cli = Cli::parse_from(["makima", "--permission-mode", "plan"]);
                    SdkSession::new(params, storage, out_tx).unwrap()
                }
            }),
            async {
                smol::Timer::after(HANG_GUARD).await;
                panic!("{RESET_INITIALIZATION_TIMEOUT}");
            },
        )
        .await;
        let previous = session.current();
        let previous_id = previous.handle.session_id.id();
        let previous_root = previous.root.target.id();
        let access = previous.root.target.state_access();
        let spec = StateSlotSpec {
            key: RESET_STATE_KEY.into(),
            scope,
            version: 1,
        };
        let slot = previous
            .handle
            .manager
            .journal()
            .register_state::<String>(spec.clone())
            .unwrap();
        slot.set(&access, RESET_STATE_VALUE.into(), Some(StateRevision(0)))
            .unwrap();
        previous.handle.drain().await.unwrap();
        let plans = storage.path().join(PLANS_DIR);
        if fail {
            std::fs::remove_dir(&plans).unwrap();
            std::fs::write(&plans, RESET_STATE_VALUE).unwrap();
        }
        let (user_tx, dispatcher) = session.spawn_dispatcher(&StopRequest::default());
        let send = |prompt: &str| {
            let message = serde_json::json!({ "type": "user", "message": { "content": prompt } });
            assert!(
                handle_sdk_message(&session, &user_tx, serde_json::from_value(message).unwrap())
                    .unwrap()
            );
        };
        send(RESET_COMMAND);
        let mut first_result = None;
        if fail {
            first_result = Some(
                futures_lite::future::or(
                    async {
                        loop {
                            let line = out_rx.recv_async().await.unwrap();
                            let message: Value = serde_json::from_str(&line).unwrap();
                            if message["type"] == "result" {
                                break message;
                            }
                        }
                    },
                    async {
                        smol::Timer::after(HANG_GUARD).await;
                        panic!("{SDK_SETTLEMENT_TIMEOUT}");
                    },
                )
                .await,
            );
            std::fs::remove_file(&plans).unwrap();
            std::fs::create_dir(&plans).unwrap();
        }
        send("/yolo");
        drop(user_tx);
        futures_lite::future::or(
            async {
                dispatcher.await.unwrap();
            },
            async {
                smol::Timer::after(HANG_GUARD).await;
                let current = session.current();
                let protocol: Vec<_> = out_rx.try_iter().collect();
                panic!("{RESET_DISPATCH_TIMEOUT}; same_runtime={}; previous={:?}; current={:?}; protocol={protocol:?}",
                    Arc::ptr_eq(&previous, &current), previous.handle.manager.snapshot(), current.handle.manager.snapshot());
            },
        )
        .await;
        let current = session.current();
        let results: Vec<Value> = first_result
            .into_iter()
            .chain(out_rx.try_iter().filter_map(|line| {
                let message: Value = serde_json::from_str(&line).unwrap();
                (message["type"] == "result").then_some(message)
            }))
            .collect();
        assert_eq!(results.len(), 2);
        assert_eq!(results[0]["is_error"], fail, "{results:?}");
        assert_eq!(results[1]["is_error"], false, "{results:?}");
        assert_eq!(
            results[1]["session_id"],
            current.handle.session_id.to_string()
        );
        assert!(current.handle.permissions.is_yolo());
        if fail {
            assert_eq!(current.handle.session_id.id(), previous_id);
            assert_eq!(current.root.target.id(), previous_root);
            assert_eq!(
                slot.get(&access).unwrap().value.as_deref(),
                Some(RESET_STATE_VALUE)
            );
            slot.set(&access, RESET_STATE_VALUE.into(), None).unwrap();
        } else {
            assert_ne!(current.handle.session_id.id(), previous_id);
            assert_ne!(current.root.target.id(), previous_root);
            let fresh = current
                .handle
                .manager
                .journal()
                .register_state::<String>(spec)
                .unwrap()
                .get(&current.root.target.state_access())
                .unwrap();
            assert_eq!(fresh.value, None);
            assert_eq!(fresh.revision, StateRevision(0));
            assert!(matches!(slot.get(&access), Err(StateError::StaleAccess)));
            assert!(matches!(
                slot.set(&access, RESET_STATE_VALUE.into(), None),
                Err(StateError::StaleAccess)
            ));
        }
        let historical = StoredSession::load(previous_id, &storage).unwrap();
        let state = historical.latest_state().unwrap();
        let agent = match scope {
            StateScope::Session => None,
            StateScope::Agent => Some(previous_root),
        };
        assert_eq!(
            state.scopes[&agent].plugins[RESET_STATE_KEY].value,
            Some(serde_json::json!(RESET_STATE_VALUE))
        );
        current.close().await.unwrap();
    });
}

/// A legacy log's queued prompts restore as held root input that waits for
/// the user: they are not continuing turns, so an explicit permission mode
/// still applies.
#[test]
fn sdk_held_legacy_queue_is_not_continuing() {
    const QUEUED: [&str; 2] = ["first queued prompt", "second queued prompt"];
    let directory = tempfile::tempdir().unwrap();
    let storage = StateDir::from_path(directory.path().to_path_buf());
    let mut saved = StoredSession::new(
        model_id(RESET_RESTORED_MODEL),
        &directory.path().to_string_lossy(),
    );
    saved.save(&storage).unwrap();
    let mut records: Vec<Value> = stored_journal(&storage, saved.id)
        .unwrap()
        .iter()
        .map(|record| serde_json::from_str(&record.payload).unwrap())
        .collect();
    records.retain(|record| !matches!(record["t"].as_str(), Some("agent" | "state")));
    records[0]["v"] = Value::from(LEGACY_LOG_VERSION);
    records[0]["model"] = Value::from(RESET_RESTORED_MODEL);
    records.push(serde_json::json!({"t": "queued", "messages": QUEUED}));
    replace_stored_journal(&storage, &saved, LEGACY_LOG_VERSION, &records);
    let mut params = reset_sdk_params(directory.path().to_path_buf());
    params.cli = Cli::parse_from([
        "makima",
        "-c",
        &saved.id.to_string(),
        "--permission-mode",
        PermissionMode::BypassPermissions.as_str(),
    ]);
    let (out_tx, _out_rx) = flume::unbounded();
    let session = SdkSession::new(params, storage, out_tx).unwrap();
    let resumed = session.current();
    assert!(resumed.handle.continuing_root().is_empty());
    assert!(resumed.handle.continuation_notice().is_none());
    assert!(resumed.handle.permissions.is_yolo());
    let actor = resumed.root.target.actor().unwrap();
    assert!(actor.input_held());
    assert_eq!(actor.snapshot().queued, QUEUED.len());
    smol::block_on(resumed.close()).unwrap();
}

#[test_case(false; "resume")]
#[test_case(true; "fork")]
fn opening_a_long_session_releases_its_load_memory(fork: bool) {
    use clap::Parser;
    let directory = tempfile::tempdir().unwrap();
    let storage = StateDir::from_path(directory.path().to_path_buf());
    let mut saved = StoredSession::new(
        model_id(RESET_RESTORED_MODEL),
        &directory.path().to_string_lossy(),
    );
    saved.push_message(Message::user("x".repeat(LONG_SESSION_BYTES)));
    saved.save(&storage).unwrap();
    let mut params = reset_sdk_params(directory.path().to_path_buf());
    let mut args = vec!["makima", "-l"];
    args.extend(fork.then_some("--fork-session"));
    params.cli = Cli::parse_from(args);
    if fork {
        let cwd = directory.path().to_string_lossy();
        let source = sdk_session_source(&params.cli, &cwd, &storage, saved.model.clone());
        assert!(matches!(
            source.unwrap(),
            SessionSource::New(seed) if seed.loaded_bytes >= LONG_SESSION_BYTES
        ));
    }
    let (out_tx, _out_rx) = flume::unbounded();
    let session = SdkSession::new(params, storage, out_tx).unwrap();
    let opened = session.current();
    assert_eq!(opened.handle.was_existing(), !fork);
    assert_eq!(opened.handle.opening_history().len(), 1);
    assert!(!opened.handle.release_load_memory());
    smol::block_on(opened.close()).unwrap();
}

#[test]
fn sdk_legacy_v2_plan_resume_preserves_saved_path_and_written_state_before_idle_reset() {
    use clap::Parser;
    let directory = tempfile::tempdir().unwrap();
    let storage = StateDir::from_path(directory.path().to_path_buf());
    let plan = directory.path().join(LEGACY_PLAN_FILE);
    std::fs::write(&plan, LEGACY_PLAN_CONTENT).unwrap();
    let mut saved = StoredSession::new(
        model_id(RESET_RESTORED_MODEL),
        &directory.path().to_string_lossy(),
    );
    saved.replace_messages(vec![Message::user(SDK_ROOT_PROMPT.into())]);
    saved.save(&storage).unwrap();
    let mut records: Vec<Value> = stored_journal(&storage, saved.id)
        .unwrap()
        .iter()
        .map(|record| serde_json::from_str(&record.payload).unwrap())
        .collect();
    records.retain(|record| !matches!(record["t"].as_str(), Some("agent" | "state")));
    records[0]["v"] = Value::from(LEGACY_LOG_VERSION);
    records[0]["model"] = Value::from(RESET_RESTORED_MODEL);
    let meta = records
        .iter_mut()
        .find(|record| record["t"] == "meta")
        .unwrap();
    meta["mode"] = Value::String(ModeId::Plan.key().into());
    meta["plan_path"] = serde_json::to_value(&plan).unwrap();
    meta["plan_written"] = Value::Bool(true);
    replace_stored_journal(&storage, &saved, LEGACY_LOG_VERSION, &records);
    let mut params = reset_sdk_params(directory.path().to_path_buf());
    params.cli = Cli::parse_from(["makima", "-c", &saved.id.to_string()]);
    let (out_tx, _out_rx) = flume::unbounded();
    let session = SdkSession::new(params, storage.clone(), out_tx).unwrap();
    let resumed = session.current();
    let root = resumed.root.target.id();
    assert_eq!(resumed.handle.session_id.id(), saved.id);
    let resumed_config = resumed.root.target.effective_config().unwrap().unwrap();
    assert_eq!(resumed_config.mode, AgentMode::Plan(plan.clone()));
    assert_eq!(resumed_config.model.id.to_string(), RESET_RESTORED_MODEL);
    let migrated = StoredSession::load(saved.id, &storage).unwrap();
    let plans = makima_agent::plan_state::plan_entries(&migrated.latest_state().unwrap()).unwrap();
    assert_eq!(plans[&root].path, plan);
    assert!(plans[&root].written);
    assert_eq!(std::fs::read_to_string(&plan).unwrap(), LEGACY_PLAN_CONTENT);
    let outcome = smol::block_on(resumed.commands.dispatch_pinned_input(
        RESET_COMMAND,
        &[],
        PinnedCommandTarget::pin(resumed.root.clone()).unwrap(),
    ));
    assert!(
        matches!(
            outcome,
            InputDispatch::Dispatched(CommandOutcome::Completed)
        ),
        "{outcome:?}"
    );
    let fresh = session.current();
    assert_ne!(fresh.handle.session_id.id(), saved.id);
    assert_ne!(fresh.root.target.id(), root);
    let fresh_config = fresh.root.target.effective_config().unwrap().unwrap();
    assert_eq!(fresh_config.model.id.to_string(), RESET_MODEL);
    assert_eq!(fresh_config.mode, AgentMode::Build);
    let fresh_state = fresh.handle.projection().fold().unwrap();
    assert!(
        makima_agent::plan_state::plan_entries(&fresh_state)
            .unwrap()
            .is_empty()
    );
    let historical = StoredSession::load(saved.id, &storage).unwrap();
    let plans =
        makima_agent::plan_state::plan_entries(&historical.latest_state().unwrap()).unwrap();
    assert_eq!(plans[&root].path, plan);
    assert!(plans[&root].written);
    assert_eq!(std::fs::read_to_string(&plan).unwrap(), LEGACY_PLAN_CONTENT);
    smol::block_on(session.drain_retired()).unwrap();
    smol::block_on(fresh.close()).unwrap();
}

fn open_test_session(cli: &Cli, cwd: &str, storage: &StateDir) -> Result<SessionOpening> {
    let params = idle_params();
    open_sdk_session(
        cli,
        cwd,
        storage,
        OpenModel {
            startup: &params.model,
            explicit: false,
            providers: &params.providers,
            policy: &params.model_policy,
        },
    )
}

#[test_case("-c", true; "valued_continue")]
#[test_case("--session-id", true; "pinned_existing")]
#[test_case("-l", true; "last")]
#[test_case("--session-id", false; "pinned_created_before_claim")]
fn sdk_open_loads_checkpoint_published_after_source_selection(flag: &str, existing: bool) {
    use clap::Parser;

    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(directory.path().to_path_buf());
        let cwd = directory.path().to_string_lossy().into_owned();
        let mut saved = StoredSession::new(model_id(STARTUP_MODEL), &cwd);
        let parent = ParentLink {
            session: MakimaId::generate(),
            message: None,
        };
        saved.set_parent(Some(parent.clone()));
        if existing {
            saved.save(&storage).unwrap();
        }
        let mut args = vec!["makima".to_owned(), flag.to_owned()];
        if flag != "-l" {
            args.push(saved.id.to_string());
        }
        let cli = Cli::parse_from(args);
        let source = sdk_session_source(&cli, &cwd, &storage, model_id(STARTUP_MODEL)).unwrap();
        let competing_lease = session_lock::claim(&storage, &saved.id).unwrap().unwrap();
        let root = AgentId::generate();
        saved.bind_root_id(root).unwrap();
        saved.set_model(model_id(RESTORED_MODEL));
        saved.push_message(Message::user(SDK_ROOT_PROMPT.into()));
        saved.meta.input_draft = Some(SDK_CHILD_PROMPT.into());
        let modes = ModeRegistry::builtin();
        let config = StoredAgentConfig {
            cwd: cwd.clone(),
            model: model_id(RESTORED_MODEL),
            thinking: None,
            fast: true,
            workflow: false,
            compaction: None,
            mode: modes
                .get(&ModeId::Build)
                .unwrap()
                .stored_snapshot(&AgentMode::Build),
            options: StoredOptions::default(),
        };
        saved.push_state(StoredStateRecord {
            seq: saved.sequence_high_water().unwrap_or_default() + 1,
            agent: Some(root),
            generation: 0,
            change: StateChange::Config(config.clone()),
        });
        saved.save(&storage).unwrap();
        let before_recovery = stored_journal(&storage, saved.id).unwrap();
        competing_lease.release().unwrap();

        let params = idle_params();
        let opening = open_session(
            &storage,
            source,
            OpenModel {
                startup: &params.model,
                explicit: false,
                providers: &params.providers,
                policy: &params.model_policy,
            },
            Some(&cwd),
        )
        .unwrap();
        assert!(opening.resumed);
        assert_eq!(opening.model.id.to_string(), RESTORED_MODEL);
        let (checkpoint, lease, recovered) = opening.recover(&storage, &modes).await.unwrap();
        checkpoint.drain().await.unwrap();
        assert!(
            stored_journal(&storage, saved.id)
                .unwrap()
                .starts_with(&before_recovery)
        );
        let durable = StoredSession::load(saved.id, &storage).unwrap();
        for session in [recovered.session(), &durable] {
            assert_eq!(session.model, model_id(RESTORED_MODEL));
            assert_eq!(session.root_agent_id(), Some(root));
            assert_eq!(session.parent(), Some(&parent));
            assert_eq!(session.messages(), saved.messages());
            assert_eq!(session.meta.input_draft.as_deref(), Some(SDK_CHILD_PROMPT));
            assert_eq!(
                session.latest_state().unwrap().scopes[&Some(root)].config,
                Some(config.clone())
            );
        }
        drop(lease);
    });
}

#[test_case(false, None, false, true; "inherits_root_config_and_rules")]
#[test_case(false, None, false, false; "inherits_disabled_yolo")]
#[test_case(false, None, true, true; "latest_inherits_root_config_and_rules")]
#[test_case(true, None, false, true; "explicit_model_overrides_source")]
#[test_case(false, Some("default"), false, true; "explicit_default_overrides_source_mode_and_yolo")]
#[test_case(false, Some("plan"), false, true; "explicit_plan_overrides_source_mode_and_yolo")]
#[test_case(false, Some("bypassPermissions"), false, false; "explicit_bypass_overrides_disabled_yolo")]
fn sdk_fork_preserves_v3_root_config_and_rules(
    explicit_model: bool,
    permission_mode: Option<&str>,
    latest: bool,
    source_yolo: bool,
) {
    use clap::Parser;

    let directory = tempfile::tempdir().unwrap();
    let storage = StateDir::from_path(directory.path().to_path_buf());
    let cwd = directory.path().to_string_lossy().into_owned();
    const FORK_OPTION: &str = "fork.setting";
    const FORK_PLUGIN: &str = "fork";
    const FORK_VALUE: &str = "preserved";
    const FORK_DEFAULT: &str = "default";
    const FORK_MODE: &str = "review";
    let destination = directory.path().join("destination");
    std::fs::create_dir(&destination).unwrap();
    let mut source = StoredSession::new(model_id(RESTORED_MODEL), &cwd);
    source.push_message(Message::user(SDK_ROOT_PROMPT.into()));
    let source_root = AgentId::generate();
    source.bind_root_id(source_root).unwrap();
    let mode = ModeDef::default_for(ModeId::Custom(FORK_MODE.into()));
    let source_config = StoredAgentConfig {
        cwd: cwd.clone(),
        model: model_id(RESTORED_MODEL),
        thinking: Some(StoredThinking::Off),
        fast: true,
        workflow: true,
        compaction: None,
        mode: mode.stored_snapshot(&AgentMode::Custom(mode.id.clone())),
        options: StoredOptions {
            values: BTreeMap::from([(FORK_OPTION.into(), FORK_VALUE.into())]),
            pending_fast_model: None,
        },
    };
    let rules = vec![StoredRule {
        tool: "bash".into(),
        scope: Some("blocked *".into()),
        effect: StoredEffect::Deny,
    }];
    for (agent, change) in [
        (
            Some(source_root),
            StateChange::Config(source_config.clone()),
        ),
        (
            None,
            StateChange::Rules {
                rules: rules.clone(),
                yolo: Some(source_yolo),
            },
        ),
        (
            None,
            StateChange::Plugin {
                key: RESET_STATE_KEY.into(),
                version: 1,
                value: Some(Value::String(RESET_STATE_VALUE.into())),
            },
        ),
    ] {
        source.push_state(StoredStateRecord {
            seq: source.next_state_seq(),
            agent,
            generation: source.history_snapshot().epoch,
            change,
        });
    }
    let mut child = source.agents()[&source_root].clone();
    child.id = AgentId::generate();
    child.parent = Some(source_root);
    child.depth = 1;
    child.transcript_key = SDK_CHILD_PROMPT.into();
    child.created_seq = source.next_state_seq();
    child.updated_seq = child.created_seq;
    source.push_agent_revision(child.created_seq, child);
    assert!(source.adopt_subagent_history(
        SDK_CHILD_PROMPT.into(),
        &HistorySnapshot::new(vec![Message::user(SDK_CHILD_PROMPT.into())]),
    ));
    source.save(&storage).unwrap();
    let source_bytes = stored_journal(&storage, source.id).unwrap();
    let mut params = reset_sdk_params(if latest {
        directory.path().to_path_buf()
    } else {
        destination.clone()
    });
    let mut args = if latest {
        vec!["makima".to_owned(), "-l".to_owned()]
    } else {
        vec!["makima".to_owned(), "-c".to_owned(), source.id.to_string()]
    };
    args.push("--fork-session".into());
    if let Some(mode) = permission_mode {
        args.extend(["--permission-mode".into(), mode.into()]);
    }
    params.cli = Cli::parse_from(args);
    params.model = Model::from_id(model_id(STARTUP_MODEL));
    params.explicit_model = explicit_model;
    params.providers = Arc::new(makima_providers::test_util::offline_registry(vec![(
        "anthropic",
        [STARTUP_MODEL, RESTORED_MODEL]
            .map(|spec| ModelInfo {
                supports_thinking: Some(true),
                supports_fast: Some(FastSupport::Supported),
                ..ModelInfo::id_only(spec.split_once('/').unwrap().1.into())
            })
            .to_vec(),
    )]));
    smol::block_on(params.session_options.replace_plugin_options(
        FORK_PLUGIN,
        vec![SessionOptionDefinition {
            id: FORK_OPTION.into(),
            owner: SessionOptionOwner::Plugin {
                plugin: FORK_PLUGIN.into(),
                generation: 1,
            },
            name: FORK_OPTION.into(),
            description: "".into(),
            category: SessionOptionCategory::Mode,
            values: [FORK_DEFAULT, FORK_VALUE].map(|value| SessionOptionValue {
                value: value.into(),
                name: value.into(),
            }).into(),
            free_value: None,
            initial_value: FORK_DEFAULT.into(),
            persistent: true,
        }],
    ))
    .unwrap();
    let expected = if explicit_model {
        STARTUP_MODEL
    } else {
        RESTORED_MODEL
    };
    let expected_cwd = params.cwd.clone();
    let (out_tx, out_rx) = flume::unbounded();
    let session = SdkSession::new(params, storage.clone(), out_tx).unwrap();
    let runtime = session.current();
    assert_ne!(runtime.handle.session_id.id(), source.id);
    assert_ne!(runtime.root.target.id(), source_root);
    assert_eq!(
        runtime
            .root
            .target
            .effective_config()
            .unwrap()
            .unwrap()
            .settings
            .model
            .id
            .to_string(),
        expected
    );
    smol::block_on(runtime.handle.drain()).unwrap();
    let saved = StoredSession::load(runtime.handle.session_id.id(), &storage).unwrap();
    assert_eq!(saved.parent().unwrap().session, source.id);
    assert_eq!(saved.messages(), source.messages());
    assert_eq!(
        saved.latest_state().unwrap().scopes[&Some(runtime.root.target.id())]
            .config
            .as_ref()
            .unwrap()
            .model,
        model_id(expected)
    );
    let state = saved.latest_state().unwrap();
    let config = state.scopes[&Some(runtime.root.target.id())]
        .config
        .as_ref()
        .unwrap();
    assert_eq!(config.cwd, expected_cwd.to_string_lossy());
    assert_eq!(config.thinking, source_config.thinking);
    assert!(config.fast);
    assert!(config.workflow);
    assert_eq!(config.options.values[FORK_OPTION], FORK_VALUE);
    assert_eq!(
        config.mode.id,
        permission_mode.map_or(FORK_MODE, |mode| {
            if mode == "plan" { "plan" } else { "build" }
        })
    );
    let yolo = permission_mode.map_or(source_yolo, |mode| mode == "bypassPermissions");
    if permission_mode.is_none() {
        assert_eq!(config.mode, source_config.mode);
    }
    assert_eq!(state.scopes[&None].rules, rules);
    assert_eq!(state.scopes[&None].yolo, Some(yolo));
    assert_eq!(runtime.handle.permissions.is_yolo(), yolo);
    assert_eq!(saved.agents().len(), 1);
    assert!(!saved.agents().contains_key(&source_root));
    assert!(saved.subagent_messages().is_empty());
    assert!(
        state
            .scopes
            .values()
            .all(|scope| !scope.plugins.contains_key(RESET_STATE_KEY))
    );
    let init: Value = serde_json::from_str(&out_rx.recv().unwrap()).unwrap();
    assert_eq!(init["subtype"], "init");
    assert_eq!(init["cwd"], expected_cwd.to_string_lossy().as_ref());
    assert_eq!(init["model"], expected.split_once('/').unwrap().1);
    assert_eq!(
        init["permissionMode"],
        permission_mode.unwrap_or(if source_yolo {
            "bypassPermissions"
        } else {
            "default"
        })
    );
    assert_eq!(stored_journal(&storage, source.id).unwrap(), source_bytes);
    smol::block_on(runtime.close()).unwrap();
}

#[test]
fn sdk_recovery_does_not_recreate_previously_resolved_missing_session() {
    use clap::Parser;

    smol::block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let storage = StateDir::from_path(directory.path().to_path_buf());
        let cwd = directory.path().to_string_lossy().into_owned();
        let mut saved = StoredSession::new(model_id(RESTORED_MODEL), &cwd);
        saved.push_message(Message::user(SDK_ROOT_PROMPT.into()));
        saved.save(&storage).unwrap();
        let cli = Cli::parse_from(["makima", "-c", &saved.id.to_string()]);
        let source = sdk_session_source(&cli, &cwd, &storage, model_id(STARTUP_MODEL)).unwrap();
        let competing_lease = session_lock::claim(&storage, &saved.id).unwrap().unwrap();
        StoredSession::delete(saved.id, &storage).unwrap();
        competing_lease.release().unwrap();

        let params = idle_params();
        let result = open_session(
            &storage,
            source,
            OpenModel {
                startup: &params.model,
                explicit: false,
                providers: &params.providers,
                policy: &params.model_policy,
            },
            Some(&cwd),
        );
        assert!(matches!(
            result,
            Err(OpenSessionError::Load(
                makima_storage::sessions::SessionError::Storage(
                    makima_storage::StorageError::NotFound(_)
                )
            ))
        ));
        assert!(
            storage
                .store()
                .unwrap()
                .journal_head(&saved.id.to_string())
                .unwrap()
                .is_none()
        );
        assert!(session_lock::claim(&storage, &saved.id).unwrap().is_some());
    });
}

#[test]
fn live_lua_repeated_reset_rebinds_observers_and_retires_old_commands() {
    let directory = tempfile::tempdir().unwrap();
    let registry = Arc::clone(ToolRegistry::global());
    let (ui, notices) = makima_lua::test_support::RecordingUi::new();
    let host = makima_lua::PluginHost::with_session_provider_preparer(
        BUNDLE,
        registry,
        CommandRegistry::new(),
        true,
        Arc::new(makima_lua::test_support::InMemoryFs::new()),
        Some(directory.path().to_path_buf()),
        None,
        makima_lua::ui_sink::HostUi::Sink(Box::new(ui)),
    )
    .unwrap();
    host.load_source("sdk_reset_live", r#"
        local slot = makima.state.register("value", { scope = "session", version = 1 })
        local held
        local resumes = 0
        slot:on_change(function(_, event)
            if event.reason == "resume" then resumes = resumes + 1 end
        end)
        makima.api.create_autocmd("SessionReset", { callback = function(ev)
            local focus = assert(makima.ui.focused_agent())
            makima.notify(makima.json.encode({ ended = ev.data.session_id, root = focus:id() }))
        end })
        makima.api.register_command({ name = "/sdk_reset_capture", tui_only = false,
            handler = function(_, ctx)
                local value, revision = slot:get(ctx)
                assert(value == nil and revision == 0, tostring(revision))
                assert(slot:set(ctx, "previous"))
                held = ctx
            end,
        })
        makima.api.register_command({ name = "/sdk_reset_probe", tui_only = false,
            handler = function(_, ctx)
                assert(resumes == 0, "fresh reset emitted resume")
                local old, err = slot:get(held)
                assert(old == nil and type(err) == "string", tostring(err))
                local value, revision = slot:get(ctx)
                assert(value == nil and revision == 0, tostring(revision))
                local snapshot = assert(makima.session.read({ session = ctx:session_id() }))
                assert(snapshot.id == ctx:session_id())
                makima.notify(makima.json.encode({ session = snapshot.id, root = ctx:agent():ref():id() }))
            end,
        })
        makima.api.register_tool({ name = "sdk_reset_active_tool", description = "exercise root-tool reset",
            schema = { type = "object", properties = {} }, handler = function(_, ctx)
                local ok, err = makima.api.run_command(ctx, "/reset")
                assert(ok == nil and type(err) == "string", tostring(err))
                makima.notify("active reset rejected")
                return "active reset rejected"
            end,
        })
    "#).unwrap();
    let mut params = reset_sdk_params(directory.path().to_path_buf());
    params.command_registry = host.command_registry();
    params.lua_handle = host.event_handle();
    let commands = params.command_registry.clone();
    let (out_tx, _out_rx) = flume::unbounded();
    let session = SdkSession::new(
        params,
        StateDir::from_path(directory.path().to_path_buf()),
        out_tx,
    )
    .unwrap();
    host.wait_for_worker_barrier_for_test();
    let run = |runtime: &Arc<SdkRuntime>, command: &str| {
        let outcome = smol::block_on(runtime.commands.dispatch_pinned_input(
            command,
            &[],
            PinnedCommandTarget::pin(runtime.root.clone()).unwrap(),
        ));
        assert!(
            matches!(
                outcome,
                InputDispatch::Dispatched(CommandOutcome::Completed)
            ),
            "{outcome:?}"
        );
    };
    for _ in 0..2 {
        let old = session.current();
        run(&old, "/sdk_reset_capture");
        run(&old, RESET_COMMAND);
        let current = session.current();
        let notice = notices.recv_timeout(HANG_GUARD).unwrap();
        let notice: Value = serde_json::from_str(&notice).unwrap();
        assert_eq!(notice["ended"], old.handle.session_id.to_string());
        assert_eq!(notice["root"], current.root.target.id().to_string());
        assert!(matches!(
            smol::block_on(old.commands.dispatch_input("/yolo", &[])),
            InputDispatch::Dispatched(CommandOutcome::Failed(_))
        ));
        assert!(SessionCoordinatorHandle::resolve(old.handle.session_id.id()).is_err());
        run(&current, "/sdk_reset_probe");
        let notice = notices.recv_timeout(HANG_GUARD).unwrap();
        let notice: Value = serde_json::from_str(&notice).unwrap();
        assert_eq!(notice["session"], current.handle.session_id.to_string());
        assert_eq!(notice["root"], current.root.target.id().to_string());
        smol::block_on(session.drain_retired()).unwrap();
    }
    let current = session.current();
    let actor = current.root.target.actor().unwrap();
    smol::block_on(async {
        actor
            .reserve_prepared_operation(None)
            .unwrap()
            .commit_when_ready(Some(ConfigChange::Patch(ConfigPatch {
                model: Some(PreparedProvider {
                    model: Model::from_id(model_id(RESET_MODEL)),
                    provider: Arc::new(ResetToolProvider),
                }),
                ..Default::default()
            })))
            .await
            .unwrap();
    });
    let ticket = smol::block_on(
        current
            .handle
            .input_tx
            .admit(AgentInput::new(SDK_ROOT_PROMPT.into(), Vec::new())),
    )
    .unwrap();
    let outcome = smol::block_on(futures_lite::future::or(ticket.wait(), async {
        smol::Timer::after(HANG_GUARD).await;
        panic!("{SDK_SETTLEMENT_TIMEOUT}");
    }));
    assert!(
        matches!(outcome, TurnOutcome::Completed { .. }),
        "{outcome:?}"
    );
    assert_eq!(notices.recv_timeout(HANG_GUARD).unwrap(), RESET_REJECTED);
    assert!(Arc::ptr_eq(&current, &session.current()));
    smol::block_on(current.close()).unwrap();
    let reloaded = StoredSession::load(current.handle.session_id.id(), &session.storage).unwrap();
    assert_eq!(reloaded.title, SDK_ROOT_PROMPT);
    session.params.lua_handle.clear_orchestration_services();
    let target = current.commands.target.clone();
    drop(current);
    drop(session);
    assert!(!commands.resolves_input_for(&target, RESET_COMMAND));
}

struct ResetToolProvider;

impl Provider for ResetToolProvider {
    fn stream_message<'a>(
        &'a self,
        _: &'a Model,
        messages: &'a [Message],
        _: &'a str,
        _: &'a Value,
        _: &'a Sender<ProviderEvent>,
        _: ModelSettings,
        _: Option<&'a SessionRef>,
        _: &'a Invocation,
        _: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
        let finished = messages.iter().flat_map(|message| &message.content).any(|block| {
            matches!(block, ContentBlock::ToolResult { tool_use_id, is_error: false, .. } if tool_use_id == RESET_TOOL)
        });
        let content = if finished {
            ContentBlock::Text {
                text: RESET_REJECTED.into(),
            }
        } else {
            ContentBlock::tool_use(RESET_TOOL, RESET_TOOL, serde_json::json!({}))
        };
        Box::pin(async move {
            Ok(StreamResponse {
                message: Message {
                    role: Role::Assistant,
                    content: vec![content],
                    ..Default::default()
                },
                usage: Default::default(),
                stop_reason: Some(if finished {
                    StopReason::EndTurn
                } else {
                    StopReason::ToolUse
                }),
            })
        })
    }
}

fn model_id(text: &str) -> ModelId {
    ModelId::parse(text).unwrap()
}

/// {id} without fast mode, which none of these models offer.
fn sdk_model(id: ModelId) -> Model {
    Model {
        fast_support: Some(makima_providers::model::FastSupport::Unsupported),
        ..Model::from_id(id)
    }
}

#[test_case(false, false, RESTORED_MODEL; "restores_recorded_model")]
#[test_case(true, false, STARTUP_MODEL; "explicit_model_overrides_recorded_model")]
#[test_case(false, true, STARTUP_MODEL; "policy_rejected_recorded_model_falls_back")]
fn sdk_startup_model_precedence(explicit: bool, reject_recorded: bool, expected: &str) {
    use clap::Parser;

    let directory = tempfile::tempdir().unwrap();
    let storage = StateDir::from_path(directory.path().to_path_buf());
    let cwd = directory.path().to_string_lossy();
    let mut saved = StoredSession::new(model_id(STARTUP_MODEL), &cwd);
    let root = AgentId::generate();
    saved.bind_root_id(root).unwrap();
    saved.push_state(StoredStateRecord {
        seq: saved.next_state_seq(),
        agent: Some(root),
        generation: 0,
        change: StateChange::Config(StoredAgentConfig {
            cwd: cwd.into_owned(),
            model: model_id(RESTORED_MODEL),
            thinking: None,
            fast: false,
            workflow: false,
            compaction: None,
            mode: ModeRegistry::builtin()
                .current(&AgentMode::Build)
                .stored_snapshot(&AgentMode::Build),
            options: StoredOptions::default(),
        }),
    });
    saved.save(&storage).unwrap();

    let mut params = reset_sdk_params(directory.path().to_path_buf());
    params.cli = Cli::parse_from(["makima", "-c", &saved.id.to_string()]);
    params.model = sdk_model(model_id(STARTUP_MODEL));
    params.explicit_model = explicit;
    params.providers = Arc::new(makima_providers::test_util::offline_ids(&["anthropic"]));
    if reject_recorded {
        params.model_policy = Arc::new(ModelPolicy::new(&[], &[RESTORED_MODEL.into()]).unwrap());
    }
    let (out_tx, out_rx) = flume::unbounded();
    let session = SdkSession::new(params, storage.clone(), out_tx).unwrap();
    let runtime = session.current();
    let init: Value = serde_json::from_str(&out_rx.recv().unwrap()).unwrap();
    assert_eq!(init["model"], expected.split_once('/').unwrap().1);
    assert_eq!(
        runtime.handle.coordinator.read().options().values()[MODEL_OPTION_ID],
        expected
    );
    smol::block_on(runtime.handle.drain()).unwrap();
    let saved = StoredSession::load(saved.id, &storage).unwrap();
    assert_eq!(
        saved.latest_state().unwrap().scopes[&Some(root)]
            .config
            .as_ref()
            .unwrap()
            .model,
        model_id(expected)
    );
    smol::block_on(runtime.close()).unwrap();
}

struct OutcomeBehavior<F>(F);

struct ReplaceAttachment;
struct RejectAttachment;

impl makima_commands::CommandBehavior for RejectAttachment {
    fn execute(
        &self,
        invocation: makima_commands::CommandInvocation,
    ) -> CommandFuture<Result<CommandOutcome, CommandError>> {
        let has_attachment = !invocation.content.attachments.is_empty();
        Box::pin(async move {
            if has_attachment {
                Err(CommandError::Producer(Arc::from(REJECTED_ATTACHMENT)))
            } else {
                Ok(CommandOutcome::Completed)
            }
        })
    }
}

impl makima_commands::CommandBehavior for ReplaceAttachment {
    fn execute(
        &self,
        invocation: makima_commands::CommandInvocation,
    ) -> CommandFuture<Result<CommandOutcome, CommandError>> {
        Box::pin(async move {
            let Some(attachment) = invocation.content.attachments.first() else {
                return Err(CommandError::Producer(Arc::from(
                    "missing command attachment",
                )));
            };
            if attachment.media_type.as_ref() != "image/png" || attachment.data.as_ref() != "AAAA" {
                return Err(CommandError::Producer(Arc::from(
                    "command attachment changed before dispatch",
                )));
            }
            Ok(CommandOutcome::AgentTurn(makima_commands::AgentTurn {
                content: CommandContent {
                    text: Arc::from("inspected"),
                    attachments: Arc::from([makima_commands::CommandAttachment {
                        media_type: Arc::from("image/jpeg"),
                        data: Arc::from("BBBB"),
                    }]),
                },
                prompt: None,
            }))
        })
    }
}

impl<F: Fn() -> CommandOutcome + Send + Sync + 'static> makima_commands::CommandBehavior
    for OutcomeBehavior<F>
{
    fn execute(
        &self,
        _invocation: makima_commands::CommandInvocation,
    ) -> CommandFuture<Result<CommandOutcome, CommandError>> {
        let outcome = self.0();
        Box::pin(async move { Ok(outcome) })
    }
}

/// Commands over a session whose root never starts, for dispatch that
/// never reaches the actor.
fn sdk_commands(registry: CommandRegistry) -> SdkCommands {
    let handle = headless::spawn_interactive_with_binding(
        idle_params(),
        Box::new(|_| {
            Box::pin(async {
                Err(AgentError::Config {
                    message: UNSTARTED_ROOT.into(),
                })
            })
        }),
        None,
        None,
    );
    SdkCommands::new(
        registry,
        &[],
        SessionCommandHost::new(
            handle.control_tx.clone(),
            unbound_coordinator(handle.session_id.id()),
            Arc::default(),
        ),
    )
    .unwrap()
}

fn idle_params() -> InteractiveParams {
    let cwd = std::env::temp_dir();
    InteractiveParams {
        answers: true,
        ..InteractiveParams::new(
            Model::from_id(model_id(STARTUP_MODEL)),
            Arc::new(makima_providers::test_util::offline_ids(&[
                "anthropic",
                "openai",
            ])),
            Arc::default(),
            Arc::new(makima_agent::ModeRegistry::builtin()),
            ProjectConfig::for_project(&cwd),
            cwd,
        )
    }
}

/// Parks every request until the test releases it, then answers. Fails once
/// the test drops the release.
struct GatedProvider {
    entered: Sender<()>,
    release: Receiver<()>,
}

impl Provider for GatedProvider {
    fn stream_message<'a>(
        &'a self,
        _: &'a Model,
        _: &'a [Message],
        _: &'a str,
        _: &'a Value,
        events: &'a Sender<ProviderEvent>,
        _: ModelSettings,
        _: Option<&'a SessionRef>,
        _invocation: &'a Invocation,
        _delivery: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
        Box::pin(async move {
            self.entered.send_async(()).await.unwrap();
            self.release
                .recv_async()
                .await
                .map_err(|_| AgentError::Config {
                    message: PROVIDER_GONE.into(),
                })?;
            let text = SDK_GATED_REPLY.to_owned();
            events
                .send(ProviderEvent::TextDelta { text: text.clone() })
                .unwrap();
            Ok(StreamResponse {
                message: Message {
                    role: Role::Assistant,
                    content: vec![ContentBlock::Text { text }],
                    ..Default::default()
                },
                usage: TokenUsage::default(),
                stop_reason: Some(StopReason::EndTurn),
            })
        })
    }
}

/// Answers with text that the limit of tokens cut off, and whose input costs
/// {SPENDING_CAP} at the price the test gives the model.
struct CutOffProvider {
    entered: Sender<()>,
}

impl Provider for CutOffProvider {
    fn stream_message<'a>(
        &'a self,
        _: &'a Model,
        _: &'a [Message],
        _: &'a str,
        _: &'a Value,
        _: &'a Sender<ProviderEvent>,
        _: ModelSettings,
        _: Option<&'a SessionRef>,
        _invocation: &'a Invocation,
        _delivery: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
        let _ = self.entered.try_send(());
        Box::pin(async {
            Ok(StreamResponse {
                message: Message {
                    role: Role::Assistant,
                    content: vec![ContentBlock::Text {
                        text: SDK_ROOT_RESPONSE.into(),
                    }],
                    ..Default::default()
                },
                usage: TokenUsage {
                    input: 1_000_000,
                    ..Default::default()
                },
                stop_reason: Some(StopReason::MaxTokens),
            })
        })
    }
}

const CONTINUE_CUT_OFF_REPLY: &str = "go on";

/// The cap that stops the continuation of a cut off reply is the result, not
/// the reply, which the assistant event already carried.
#[test]
fn spending_cap_is_the_result_of_a_cut_off_reply() {
    let (entered, entering) = flume::unbounded();
    let mut params = idle_params();
    params.model.pricing.input = SPENDING_CAP;
    params.config.max_budget_usd = Some(SPENDING_CAP);
    params.prompt_slots = PromptSlotSource::new(|| {
        let (sender, receiver) = flume::bounded(1);
        let mut slots = ResolvedSlots::default();
        slots.set_text(TextId::OutputLimit, Arc::from(CONTINUE_CUT_OFF_REPLY));
        sender.send(slots).unwrap();
        receiver
    });
    let session = sdk_session(
        params,
        Arc::new(CutOffProvider { entered }),
        entering,
        flume::unbounded().0,
    );
    let result = session.next_result();
    assert_eq!(result["is_error"], true);
    assert_eq!(
        result["result"],
        format!("{BUDGET_SPENT}: ${SPENDING_CAP:.4} of ${SPENDING_CAP}")
    );
}

struct GatedSdkBackend(Arc<dyn Provider>);

impl ProviderBackend for GatedSdkBackend {
    fn prepare(
        &self,
        model: Model,
        _: ModelInfo,
    ) -> BoxFuture<'static, Result<PreparedProvider, AgentError>> {
        let provider = Arc::clone(&self.0);
        Box::pin(async move { Ok(PreparedProvider { model, provider }) })
    }

    fn discover(&self, _: bool) -> Option<BoxFuture<'static, Result<Vec<ModelInfo>, AgentError>>> {
        None
    }

    fn login(
        &self,
        _: String,
        _: Value,
        _: Arc<dyn InteractionService>,
    ) -> BoxFuture<'static, Result<Option<String>, AgentError>> {
        Box::pin(async { Ok(None) })
    }

    fn auth_status(&self, _: Option<Value>) -> BoxFuture<'static, Result<AuthStatus, AgentError>> {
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

struct PendingSdkSession {
    handle: InteractiveHandle,
    coordinator: makima_agent::session::coordinator::SessionCoordinatorHandle,
    shared: Arc<Mutex<Shared>>,
    pump: smol::Task<()>,
    out_rx: Receiver<String>,
    entering: Receiver<()>,
    release: Sender<()>,
}

/// An SDK session whose provider parks every request until released,
/// with one turn admitted and already streaming.
fn pending_sdk_session() -> PendingSdkSession {
    let (entered, entering) = flume::bounded(1);
    let (release, released) = flume::unbounded();
    let provider = Arc::new(GatedProvider {
        entered,
        release: released,
    });
    sdk_session(idle_params(), provider, entering, release)
}

/// An SDK session on {provider}, with one turn admitted once {entering} says
/// that its first request arrived. {release} lets the test end the input.
fn sdk_session(
    params: InteractiveParams,
    provider: Arc<dyn Provider>,
    entering: Receiver<()>,
    release: Sender<()>,
) -> PendingSdkSession {
    let session = idle_sdk_session(params, provider, entering, release);
    session.admit();
    session
}

fn idle_sdk_session(
    params: InteractiveParams,
    provider: Arc<dyn Provider>,
    entering: Receiver<()>,
    release: Sender<()>,
) -> PendingSdkSession {
    let handle = headless::spawn_interactive_with_binding(
        params,
        Box::new(move |model| Box::pin(async move { Ok(PreparedProvider { model, provider }) })),
        None,
        None,
    );
    smol::block_on(handle.initialized_root()).unwrap();
    let coordinator = unbound_coordinator(handle.session_id.id());
    let shared = Arc::new(Mutex::new(Shared::new()));
    let (out_tx, out_rx) = flume::unbounded();
    let pump = EventPump {
        writer: SdkWriter {
            session_id: handle.session_id.clone(),
            out_tx,
        },
        shared: Arc::clone(&shared),
        read: coordinator.read(),
        permissions: Arc::clone(&handle.permissions),
        answers: handle.answers.clone(),
        include_partial_messages: false,
        synth: StreamSynth::new(),
        result_text: String::new(),
        cost: None,
        outside_turns_cost: None,
        terminal_run_id: None,
    }
    .spawn(handle.events.subscribe());
    PendingSdkSession {
        handle,
        coordinator,
        shared,
        pump,
        out_rx,
        entering,
        release,
    }
}

/// What starts a turn that no message asked for.
#[derive(Clone, Copy, PartialEq)]
enum Unprompted {
    Report,
    /// A turn that a plugin starts after the latest one.
    FollowUp,
}

impl Unprompted {
    const TEXT: &str = "text of the turn that nobody asked for";

    fn start(self, actor: &AgentActorHandle) {
        match self {
            Self::Report => actor.receive_report(Self::TEXT).unwrap(),
            Self::FollowUp => drop(actor.follow_up(Self::TEXT).unwrap()),
        }
    }
}

/// A session whose first message has its result, so that a follow-up can
/// start.
fn sdk_session_after_a_message() -> (PendingSdkSession, AgentActorHandle) {
    let (entered, entering) = flume::bounded(1);
    let (release, released) = flume::unbounded();
    let provider = Arc::new(GatedProvider {
        entered,
        release: released,
    });
    let session = idle_sdk_session(idle_params(), provider, entering, release);
    let root = smol::block_on(session.handle.initialized_root()).unwrap();
    let actor = root.actor().unwrap();
    session.admit();
    session.release.send(()).unwrap();
    session.next_result();
    smol::block_on(actor.runtime_barrier()).unwrap();
    (session, actor)
}

/// A message can join a turn that no message asked for. It gets the one result
/// of that turn, and the next message gets its own.
#[test_case(Unprompted::Report, false ; "turn_of_a_report_completed")]
#[test_case(Unprompted::Report, true ; "turn_of_a_report_interrupted")]
#[test_case(Unprompted::FollowUp, false ; "follow_up_completed")]
#[test_case(Unprompted::FollowUp, true ; "follow_up_interrupted")]
fn a_message_that_joins_an_unprompted_turn_gets_its_result(
    unprompted: Unprompted,
    interrupt: bool,
) {
    let (session, actor) = sdk_session_after_a_message();
    unprompted.start(&actor);
    session.entering.recv_timeout(HANG_GUARD).unwrap();
    let turn = actor.latest_ticket().unwrap().turn_id();

    let message = AgentInput::new(SDK_ROOT_PROMPT.into(), Vec::new());
    let admitted = smol::block_on(admit_sdk_turn(&session.shared, &session.handle, message));
    assert_eq!(admitted, Ok(true));
    assert_eq!(actor.latest_ticket().unwrap().turn_id(), turn);
    let requests = if interrupt {
        cancel_sdk_work(&session.shared);
        0
    } else {
        session.release.send(()).unwrap();
        session.entering.recv_timeout(HANG_GUARD).unwrap();
        session.release.send(()).unwrap();
        2
    };
    let result = session.next_result();
    assert_eq!(result["is_error"], interrupt);
    assert_eq!(result["num_turns"], requests);
    assert!(session.shared.lock_unpoisoned().work.is_empty());

    session.admit();
    session.release.send(()).unwrap();
    let next = session.next_result();
    assert_eq!(next["is_error"], false);
    assert_eq!(next["num_turns"], 1);
}

/// Two messages join a turn that no message asked for and wait when the
/// provider answers or fails. Together they get the one result of the turn,
/// and a failure leaves them in the history.
#[test_case(Unprompted::Report, false ; "turn_of_a_report_answered")]
#[test_case(Unprompted::Report, true ; "turn_of_a_report_provider_fails")]
#[test_case(Unprompted::FollowUp, false ; "follow_up_answered")]
#[test_case(Unprompted::FollowUp, true ; "follow_up_provider_fails")]
fn messages_that_join_an_unprompted_turn_share_one_result(unprompted: Unprompted, fails: bool) {
    const MESSAGES: [&str; 2] = ["first message", "second message"];
    let (mut session, actor) = sdk_session_after_a_message();
    unprompted.start(&actor);
    session.entering.recv_timeout(HANG_GUARD).unwrap();
    let turn = actor.latest_ticket().unwrap();
    for message in MESSAGES {
        let message = AgentInput::new(message.into(), Vec::new());
        let admitted = smol::block_on(admit_sdk_turn(&session.shared, &session.handle, message));
        assert_eq!(admitted, Ok(true));
        assert_eq!(actor.latest_ticket().unwrap().turn_id(), turn.turn_id());
    }
    if fails {
        session.release = flume::unbounded().0;
    } else {
        session.release.send(()).unwrap();
        session.entering.recv_timeout(HANG_GUARD).unwrap();
        session.release.send(()).unwrap();
    }
    let result = session.next_result();
    assert_eq!(result["is_error"], fails);
    let history = actor.committed_history();
    let kept: Vec<_> = history
        .iter()
        .filter_map(|message| message.display_text.as_deref())
        .collect();
    assert_eq!(kept, MESSAGES);

    session.admit();
    if !fails {
        session.release.send(()).unwrap();
    }
    let next = session.next_result();
    assert_eq!(next["is_error"], fails);
    assert_eq!(next["num_turns"], u32::from(!fails));
}

/// A turn that no message asked for has nothing to say before it starts.
/// Cancelled by then, it gives one result to a message that joined it, and is
/// not mentioned to a client that sent none.
#[test_case(Unprompted::Report, true ; "turn_of_a_report_message_joined")]
#[test_case(Unprompted::Report, false ; "turn_of_a_report_no_message")]
#[test_case(Unprompted::FollowUp, true ; "follow_up_message_joined")]
#[test_case(Unprompted::FollowUp, false ; "follow_up_no_message")]
fn an_unprompted_turn_cancelled_before_it_starts_has_a_result_only_for_a_message(
    unprompted: Unprompted,
    joined: bool,
) {
    let (session, actor) = sdk_session_after_a_message();
    let (popped, start) = actor.checkpoints().pause(ActorCheckpoint::AfterPop);
    unprompted.start(&actor);
    popped.recv_timeout(HANG_GUARD).unwrap();
    let turn = actor.latest_ticket().unwrap();
    if joined {
        let message = AgentInput::new(SDK_ROOT_PROMPT.into(), Vec::new());
        let admitted = smol::block_on(admit_sdk_turn(&session.shared, &session.handle, message));
        assert_eq!(admitted, Ok(true));
        assert_eq!(actor.latest_ticket().unwrap().turn_id(), turn.turn_id());
        cancel_sdk_work(&session.shared);
    } else {
        actor.cancel_turn(turn.turn_id()).unwrap();
    }
    start.send(()).unwrap();
    let outcome = smol::block_on(turn.wait());
    assert!(matches!(outcome, TurnOutcome::Cancelled { .. }));

    match unprompted {
        // The report was not taken, so it starts another turn.
        Unprompted::Report => session.entering.recv_timeout(HANG_GUARD).unwrap(),
        Unprompted::FollowUp => session.admit(),
    }
    session.release.send(()).unwrap();
    if joined {
        let result = session.next_result();
        assert_eq!(result["is_error"], true);
        assert_eq!(result["num_turns"], 0);
    }
    let mut lines = Vec::new();
    while lines
        .last()
        .is_none_or(|line: &Value| line["type"] != "result")
    {
        let line = session.out_rx.recv_timeout(HANG_GUARD).unwrap();
        lines.push(serde_json::from_str(&line).unwrap());
    }
    let [answer, result] = &lines[..] else {
        panic!("the other turn has one answer and one result: {lines:?}");
    };
    assert_eq!(answer["type"], "assistant");
    assert_eq!(result["is_error"], false);
    assert_eq!(result["num_turns"], 1);
}

/// A stop request cancels the turn in flight as an interrupt does, and its
/// result reaches the client before the session ends.
#[test]
fn a_stop_request_cancels_the_turn_in_flight_and_reports_it() {
    let session = pending_sdk_session();
    let stop = StopRequest::default();
    stop.request_for_test();
    smol::block_on(finish_unless_stopped(
        &stop,
        &session.shared,
        &session.handle.manager,
        finish_in_flight(
            &session.shared,
            &session.handle.manager,
            &session.handle.answers,
            async { Ok(()) },
            None,
        ),
    ))
    .unwrap();
    let result = session
        .out_rx
        .try_iter()
        .map(|line| serde_json::from_str::<Value>(&line).unwrap())
        .find(|message| message["type"] == "result")
        .expect("the cancelled turn reported before the stop went on");
    assert_eq!(result["is_error"], true);
    assert_eq!(result["subtype"], SDK_ERROR_RESULT_SUBTYPE);
    smol::block_on(session.coordinator.close()).unwrap();
}

#[test_case(false ; "waiting_for_a_line")]
#[test_case(true ; "with_a_line_waiting")]
fn a_stop_request_ends_the_input(line_waits: bool) {
    let (input, lines) = flume::unbounded();
    if line_waits {
        input.send(Ok(SDK_ROOT_PROMPT.to_owned())).unwrap();
    }
    let stop = StopRequest::default();
    stop.request_for_test();
    assert!(next_line(&lines, &stop).is_none());
}

#[test]
fn a_queued_prompt_does_not_start_after_a_stop() {
    let (queue, queued) = flume::unbounded();
    queue
        .send((SDK_ROOT_PROMPT.to_owned(), Vec::new()))
        .unwrap();
    let stop = StopRequest::default();
    stop.request_for_test();
    assert!(smol::block_on(next_prompt(&queued, &stop)).is_none());
}

#[test]
fn lines_are_read_until_the_input_ends() {
    const INPUT: &[u8] = b"first\n\nlast\n";
    let lines = read_lines(INPUT);
    let stop = StopRequest::default();
    let read: Vec<String> = iter::from_fn(|| next_line(&lines, &stop))
        .map(Result::unwrap)
        .collect();
    assert_eq!(read, ["first", "", "last"]);
}

impl PendingSdkSession {
    fn admit(&self) {
        let input = AgentInput::new(SDK_ROOT_PROMPT.into(), Vec::new());
        assert_eq!(
            smol::block_on(admit_sdk_turn(&self.shared, &self.handle, input)),
            Ok(true)
        );
        self.entering.recv_timeout(HANG_GUARD).unwrap();
    }

    fn next_result(&self) -> Value {
        loop {
            let line = self.out_rx.recv_timeout(HANG_GUARD).unwrap();
            let message: Value = serde_json::from_str(&line).unwrap();
            if message["type"] == "result" {
                return message;
            }
        }
    }

    /// Ends input the way stdin EOF does: the turn in flight must hold
    /// the session open until the provider is released, then report.
    fn end_input(self) -> Vec<Value> {
        let mut finishing = Box::pin(finish_in_flight(
            &self.shared,
            &self.handle.manager,
            &self.handle.answers,
            async { Ok(()) },
            None,
        ));
        assert!(
            smol::block_on(futures_lite::future::poll_once(&mut finishing)).is_none(),
            "input end must wait for the turn in flight"
        );
        self.release.send(()).unwrap();
        smol::block_on(finishing).unwrap();
        let PendingSdkSession {
            handle,
            coordinator,
            shared,
            pump,
            out_rx,
            ..
        } = self;
        let InteractiveHandle { input_tx, task, .. } = handle;
        drop(input_tx);
        smol::block_on(futures_lite::future::or(
            async {
                task.await;
                pump.await;
            },
            async {
                smol::Timer::after(HANG_GUARD).await;
                panic!("{SDK_SETTLEMENT_TIMEOUT}");
            },
        ));
        assert!(shared.lock_unpoisoned().work.is_empty());
        smol::block_on(coordinator.close()).unwrap();
        out_rx
            .try_iter()
            .map(|line| serde_json::from_str::<Value>(&line).unwrap())
            .filter(|message| message["type"] == "result")
            .collect()
    }
}

/// `echo prompt | makima` must work: the end of input waits for the turn
/// in flight, reports it, then lets the session end. A permission ask
/// left open is denied, since no answer can arrive any more.
#[test]
fn input_end_finishes_in_flight_turn_then_exits() {
    const REQUEST_ID: &str = "open ask";
    let session = pending_sdk_session();
    let root = smol::block_on(session.handle.initialized_root()).unwrap();
    let pending = session.handle.answers.register(root.id());
    session
        .shared
        .lock_unpoisoned()
        .pending
        .insert(REQUEST_ID.into(), pending.key());
    let results = session.end_input();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0]["is_error"], false);
    assert_eq!(results[0]["result"], SDK_GATED_REPLY);
    assert_eq!(pending.try_recv().unwrap(), PermissionAnswer::Deny.encode());
}

/// Answers with a call of [`BACKGROUND_TOOL`], then with its text.
struct BackgroundCallProvider {
    entered: Sender<()>,
    calls: AtomicUsize,
}

impl Provider for BackgroundCallProvider {
    fn stream_message<'a>(
        &'a self,
        _: &'a Model,
        _: &'a [Message],
        _: &'a str,
        _: &'a Value,
        events: &'a Sender<ProviderEvent>,
        _: ModelSettings,
        _: Option<&'a SessionRef>,
        _: &'a Invocation,
        _: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
        Box::pin(async move {
            let _ = self.entered.try_send(());
            let (content, stop_reason) = if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                let call = ContentBlock::tool_use(BACKGROUND_TOOL, BACKGROUND_TOOL, Value::Null);
                (call, StopReason::ToolUse)
            } else {
                let text = SDK_GATED_REPLY.to_owned();
                events
                    .send(ProviderEvent::TextDelta { text: text.clone() })
                    .unwrap();
                (ContentBlock::Text { text }, StopReason::EndTurn)
            };
            Ok(StreamResponse {
                message: Message {
                    role: Role::Assistant,
                    content: vec![content],
                    ..Default::default()
                },
                usage: TokenUsage::default(),
                stop_reason: Some(stop_reason),
            })
        })
    }
}

/// The input ends while a call runs in the background: its result still
/// arrives and starts a turn, which reports before the session ends.
#[test]
fn input_end_waits_for_a_background_call() {
    let (entered, entering) = flume::bounded(1);
    let (release, released) = flume::bounded(1);
    let tool = local_tool(ToolAudience::all(), move |_, ctx| {
        let released = released.clone();
        Box::pin(async move {
            ctx.call.unwrap().move_home(MovedBy::Tool).unwrap();
            released.recv_async().await.unwrap();
            Ok(BACKGROUND_OUTPUT.into())
        })
    });
    let mut params = idle_params();
    params.local_tools = Arc::new(HashMap::from([(BACKGROUND_TOOL.to_owned(), tool)]));
    let provider = Arc::new(BackgroundCallProvider {
        entered,
        calls: AtomicUsize::new(0),
    });
    let session = sdk_session(params, provider, entering, release);
    let root = smol::block_on(session.handle.initialized_root()).unwrap();
    let first_turn = root.actor().unwrap().latest_ticket().unwrap();
    smol::block_on(first_turn.wait());
    let results = session.end_input();
    let [first, woken] = &results[..] else {
        panic!("{results:?}");
    };
    for result in [first, woken] {
        assert_eq!(result["is_error"], false);
        assert_eq!(result["result"], SDK_GATED_REPLY);
    }
}

/// The parent died mid-turn: stdout broke and the pump stopped before the
/// turn's outcome, yet input end must not wait on work nobody reports,
/// nor on a dispatch stuck behind a command's handler.
#[test_case(false ; "with_dispatch_done")]
#[test_case(true ; "with_dispatch_stuck_on_a_handler")]
fn input_end_exits_once_the_output_is_gone(stuck: bool) {
    let PendingSdkSession {
        handle,
        coordinator,
        shared,
        pump,
        out_rx,
        release,
        ..
    } = pending_sdk_session();
    drop(out_rx);
    release.send(()).unwrap();
    let InteractiveHandle {
        input_tx,
        task,
        manager,
        answers,
        ..
    } = handle;
    smol::block_on(futures_lite::future::or(
        async {
            pump.await;
            finish_in_flight(
                &shared,
                &manager,
                &answers,
                async {
                    if stuck {
                        std::future::pending::<()>().await;
                    }
                    Ok(())
                },
                None,
            )
            .await
            .unwrap();
            drop(input_tx);
            task.await;
        },
        async {
            smol::Timer::after(HANG_GUARD).await;
            panic!("{SDK_SETTLEMENT_TIMEOUT}");
        },
    ));
    assert_eq!(
        begin_sdk_operation(&shared, LocalOperation::Compaction, local_work()),
        Err(OUTPUT_CLOSED)
    );
    smol::block_on(coordinator.close()).unwrap();
}

/// Stdout is already gone when the session opens: it was published, so it
/// must close rather than keep its id and lease.
#[test]
fn a_failed_start_closes_the_published_session() {
    let directory = tempfile::tempdir().unwrap();
    let cwd = directory.path().to_path_buf();
    let storage = StateDir::from_path(cwd.clone());
    let id = MakimaId::generate();
    let mut params = reset_sdk_params(cwd);
    params.cli = Cli::parse_from(["makima", "--session-id", &id.to_string()]);
    let (out_tx, out_rx) = flume::unbounded();
    drop(out_rx);
    assert!(SdkSession::new(params, storage.clone(), out_tx).is_err());
    assert!(SessionCoordinatorHandle::resolve(id).is_err());
    storage
        .store()
        .unwrap()
        .claim(&id.to_string(), FAKE_PID, None)
        .unwrap()
        .expect("the lease is released");
}

/// A session with one runtime that a reset retired but did not close yet.
fn session_with_a_retired_runtime(
    directory: &tempfile::TempDir,
) -> (Arc<SdkSession>, Arc<SdkRuntime>, Receiver<String>) {
    let cwd = directory.path().to_path_buf();
    let (out_tx, out_rx) = flume::unbounded();
    let session = SdkSession::new(
        reset_sdk_params(cwd.clone()),
        StateDir::from_path(cwd.clone()),
        out_tx,
    )
    .unwrap();
    let seed = ResetSeed::new(model_id(RESET_MODEL), &cwd);
    let retired = smol::block_on(SdkRuntime::prepare(&session, Some(seed))).unwrap();
    session.retired.lock_unpoisoned().push(Arc::clone(&retired));
    (session, retired, out_rx)
}

/// Once the output is gone the dispatcher is dropped, which else closes the
/// runtimes that resets retired.
#[test]
fn session_end_closes_retired_runtimes_after_output_loss() {
    let directory = tempfile::tempdir().unwrap();
    let (session, retired, _out_rx) = session_with_a_retired_runtime(&directory);
    let current = session.current();
    close_output(&current.shared);
    end_session(session, std::future::pending(), &StopRequest::default()).unwrap();
    for runtime in [current, retired] {
        let id = runtime.handle.session_id.id();
        assert!(SessionCoordinatorHandle::resolve(id).is_err());
    }
}

/// The stdout writer ends once every sender is gone, so a close that fails
/// must still close the rest and let go of the output.
#[test]
fn a_failed_close_still_ends_the_session() {
    let directory = tempfile::tempdir().unwrap();
    let (session, retired, out_rx) = session_with_a_retired_runtime(&directory);
    let current_id = session.current().handle.session_id.id();
    smol::block_on(retired.handle.writer().unwrap().close()).unwrap();
    drop(retired);
    assert!(end_session(session, async { Ok(()) }, &StopRequest::default()).is_err());
    assert!(SessionCoordinatorHandle::resolve(current_id).is_err());
    assert!(out_rx.is_disconnected());
}

/// A plugin's run_command reaches the agent it pinned, at its hop depth,
/// as in the TUI, rather than the root at depth zero.
#[test]
fn command_runner_runs_on_the_pinned_agent_at_its_depth() {
    struct Pinned(Sender<(Option<AgentId>, usize)>);
    impl makima_commands::CommandBehavior for Pinned {
        fn execute(
            &self,
            invocation: makima_commands::CommandInvocation,
        ) -> CommandFuture<Result<CommandOutcome, CommandError>> {
            let pinned = invocation
                .admission_context::<PinnedCommandTarget>()
                .map(|pinned| {
                    pinned.validate().unwrap();
                    pinned.target.id()
                });
            self.0.send((pinned, invocation.depth)).unwrap();
            Box::pin(async { Ok(CommandOutcome::Completed) })
        }
    }
    let session = pending_sdk_session();
    let root = smol::block_on(session.handle.initialized_root()).unwrap();
    let registry = CommandRegistry::new();
    let (seen_tx, seen) = flume::unbounded();
    let mut pinned = registration(PINNED_COMMAND, || CommandOutcome::Completed);
    pinned.behavior = Arc::new(Pinned(seen_tx));
    let plugin = registry.create_producer(makima_commands::ProducerPrecedence::Plugin);
    plugin.replace(vec![pinned]).unwrap();
    let commands = sdk_commands(registry.clone());
    let runner = makima_lua::orchestration::command_runner(
        registry,
        commands.target.clone(),
        makima_lua::orchestration::headless_outcomes(&session.handle),
    );
    smol::block_on(runner(
        PINNED_COMMAND.into(),
        PINNED_DEPTH,
        PinnedCommandTarget::pin(TrustedTarget {
            target: root.clone(),
            template: makima_agent::tools::cli_tool_ctx(std::env::temp_dir()),
        })
        .unwrap(),
    ))
    .unwrap();
    assert_eq!(
        seen.try_recv().unwrap(),
        (Some(root.id()), usize::from(PINNED_DEPTH))
    );
    session.end_input();
}

fn handler_error() -> CommandError {
    CommandError::Producer(Arc::from(HANDLER_ERR))
}

#[test_case(true ; "model_turn_joins_the_root_turn")]
#[test_case(false ; "handler_error_fails_the_call")]
fn command_runner_runs_the_outcome_or_fails_with_the_handler(turn: bool) {
    let session = pending_sdk_session();
    let root = smol::block_on(session.handle.initialized_root()).unwrap();
    let actor = root.actor().unwrap();
    let running = actor.latest_ticket().unwrap().turn_id();
    let outcome = move || {
        if turn {
            CommandOutcome::AgentTurn(makima_commands::AgentTurn {
                content: CommandContent::from(SDK_ROOT_PROMPT),
                prompt: None,
            })
        } else {
            CommandOutcome::Failed(handler_error())
        }
    };
    let registry = CommandRegistry::new();
    let plugin = registry.create_producer(makima_commands::ProducerPrecedence::Plugin);
    plugin
        .replace(vec![registration(PINNED_COMMAND, outcome)])
        .unwrap();
    let commands = sdk_commands(registry.clone());
    let runner = makima_lua::orchestration::command_runner(
        registry,
        commands.target.clone(),
        makima_lua::orchestration::headless_outcomes(&session.handle),
    );
    let result = smol::block_on(runner(
        PINNED_COMMAND.into(),
        PINNED_DEPTH,
        PinnedCommandTarget::pin(TrustedTarget {
            target: root.clone(),
            template: makima_agent::tools::cli_tool_ctx(std::env::temp_dir()),
        })
        .unwrap(),
    ));
    assert_eq!(actor.latest_ticket().unwrap().turn_id(), running);
    if turn {
        assert_eq!(result, Ok(()));
        session.release.send(()).unwrap();
        session.entering.recv_timeout(HANG_GUARD).unwrap();
    } else {
        assert_eq!(result, Err(handler_error().to_string()));
    }
    assert_eq!(session.end_input().len(), 1);
}

#[test]
fn protocol_reports_auth_failure_without_an_answer() {
    let directory = tempfile::tempdir().unwrap();
    let storage = StateDir::from_path(directory.path().to_path_buf());
    let mut params = reset_sdk_params(directory.path().to_path_buf());
    let model_id = &params.model.id;
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    let source = format!(
        r#"
        makima.api.register_provider({{
            id = "{RESET_PROVIDER}",
            display_name = "{RESET_PROVIDER}",
            models = {{{{ id = "{model_id}" }}}},
            prepare = function()
                return {{ stream = function()
                    return nil, {{ status = {SDK_UNAUTHORIZED_STATUS} }}
                end }}
            end,
        }})
        "#
    );
    host.load_source(RESET_PROVIDER, &source).unwrap();
    params.providers = host
        .provider_registry(params.timeouts, ModelTiers::default())
        .unwrap();

    let (out_tx, out_rx) = flume::unbounded();
    let session = SdkSession::new(params, storage, out_tx).unwrap();
    let (user_tx, dispatcher) = session.spawn_dispatcher(&StopRequest::default());
    let prompt = serde_json::json!({"type": "user", "message": {"content": SDK_ROOT_PROMPT}});
    assert!(
        handle_sdk_message(&session, &user_tx, serde_json::from_value(prompt).unwrap()).unwrap()
    );

    let deadline = Instant::now() + HANG_GUARD;
    let result = from_fn(|| out_rx.recv_deadline(deadline).ok())
        .map(|line| serde_json::from_str::<Value>(&line).unwrap())
        .find(|message| message["type"] == "result");
    drop(user_tx);
    smol::block_on(dispatcher).unwrap();
    smol::block_on(session.current().close()).unwrap();
    let result = result.expect(SDK_AUTH_RESULT_TIMEOUT);
    assert_eq!(result["is_error"], true);
    assert_eq!(result["subtype"], SDK_ERROR_RESULT_SUBTYPE);
    assert_eq!(result["result"], AUTH_FAILED_MESSAGE);
}

/// With continuation off, prompts queued behind a running root turn stay
/// held for the user on reopen: nothing continues, so there is no notice
/// and an explicit permission mode applies.
#[test]
fn sdk_continuation_off_holds_queued_root_prompts() {
    const QUEUED: [&str; 2] = ["first queued root prompt", "second queued root prompt"];
    // SAFETY: `just test` runs nextest, which gives every test its own
    // process, so no other test thread exists to read the environment, and
    // this line runs before this test starts any thread. Under a shared
    // `cargo test` process the variable would leak into other tests.
    unsafe { std::env::set_var(CONTINUE_ALL_AGENTS_ENV, CONTINUATION_OFF) };
    let directory = tempfile::tempdir().unwrap();
    let cwd = directory.path();
    let (entered, requests) = flume::unbounded();
    let (_release, released) = flume::unbounded();
    let launch = |cli: Cli| {
        let (out_tx, out_rx) = flume::unbounded();
        let mut params = reset_sdk_params(cwd.to_path_buf());
        params.cli = cli;
        params.providers = Arc::new(ProviderRegistry::new(
            vec![RegisteredProvider {
                id: RESET_PROVIDER.into(),
                display_name: RESET_PROVIDER.into(),
                models: vec![ModelInfo::id_only(params.model.id.id.to_string())],
                backend: Arc::new(GatedSdkBackend(Arc::new(GatedProvider {
                    entered: entered.clone(),
                    release: released.clone(),
                }))),
                auth: Default::default(),
                docs: None,
            }],
            ModelTiers::default(),
        ));
        let session = SdkSession::new(params, StateDir::from_path(cwd.to_path_buf()), out_tx);
        (session, out_rx)
    };
    let (session, _output) = launch(Cli::parse_from(["makima"]));
    let session = session.unwrap();
    let runtime = session.current();
    let id = runtime.handle.session_id.id().to_string();
    let (user_tx, dispatcher) = session.spawn_dispatcher(&StopRequest::default());
    user_tx.send((SDK_ROOT_PROMPT.into(), Vec::new())).unwrap();
    requests.recv_timeout(HANG_GUARD).unwrap();
    let actor = runtime.root.target.actor().unwrap();
    for prompt in QUEUED {
        actor
            .submit(
                AgentInput::new(prompt.into(), Vec::new()),
                None,
                prompt.into(),
                TurnAdmissionOptions {
                    when: SubmitWhen::Queue,
                    provenance: TurnProvenance {
                        origin: TurnOrigin::User,
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .unwrap();
    }
    drop(user_tx);
    smol::block_on(dispatcher).unwrap();
    smol::block_on(runtime.close()).unwrap();
    drop((actor, runtime, session));

    let (resumed, _output) = launch(Cli::parse_from([
        "makima",
        "-c",
        &id,
        "--permission-mode",
        PermissionMode::BypassPermissions.as_str(),
    ]));
    let resumed = resumed.unwrap();
    let runtime = resumed.current();
    assert!(runtime.handle.continuing_root().is_empty());
    assert!(runtime.handle.continuation_notice().is_none());
    assert!(runtime.handle.permissions.is_yolo());
    let actor = runtime.root.target.actor().unwrap();
    assert!(actor.input_held());
    assert_eq!(actor.snapshot().queued, QUEUED.len());
    smol::block_on(runtime.close()).unwrap();
}

#[test_case(None, false, false; "implicit_default_without_saved_override")]
#[test_case(Some(PermissionMode::Default), false, false; "explicit_default_without_saved_override")]
#[test_case(Some(PermissionMode::BypassPermissions), false, false; "bypass_without_saved_override")]
#[test_case(Some(PermissionMode::Default), true, false; "same_saved_mode")]
#[test_case(Some(PermissionMode::BypassPermissions), true, false; "bypass_conflicts_with_saved_default")]
#[test_case(Some(PermissionMode::Default), false, true; "explicit_default_overrides_yolo_without_saved_override")]
fn sdk_permission_mode_with_pending_root(
    resume_mode: Option<PermissionMode>,
    save_default: bool,
    yolo: bool,
) {
    let directory = tempfile::tempdir().unwrap();
    let cwd = directory.path();
    let (entered, requests) = flume::unbounded();
    let (release, released) = flume::unbounded();
    let launch = |cli: Cli| {
        let (out_tx, out_rx) = flume::unbounded();
        let mut params = reset_sdk_params(cwd.to_path_buf());
        params.permissions_config.yolo = cli.yolo;
        params.cli = cli;
        params.providers = Arc::new(ProviderRegistry::new(
            vec![RegisteredProvider {
                id: RESET_PROVIDER.into(),
                display_name: RESET_PROVIDER.into(),
                models: vec![ModelInfo::id_only(params.model.id.id.to_string())],
                backend: Arc::new(GatedSdkBackend(Arc::new(GatedProvider {
                    entered: entered.clone(),
                    release: released.clone(),
                }))),
                auth: Default::default(),
                docs: None,
            }],
            ModelTiers::default(),
        ));
        let session = SdkSession::new(params, StateDir::from_path(cwd.to_path_buf()), out_tx);
        (session, out_rx)
    };
    let startup_mode = PermissionMode::Default.as_str();
    let mut startup_args = vec!["makima"];
    if save_default {
        startup_args.extend(["--permission-mode", startup_mode]);
    }
    let (session, _output) = launch(Cli::parse_from(startup_args));
    let session = session.unwrap();
    let runtime = session.current();
    assert_eq!(
        runtime.handle.permissions.persisted_yolo(),
        save_default.then_some(false)
    );
    let id = runtime.handle.session_id.id();
    let (user_tx, dispatcher) = session.spawn_dispatcher(&StopRequest::default());
    user_tx.send((SDK_ROOT_PROMPT.into(), Vec::new())).unwrap();
    requests.recv_timeout(HANG_GUARD).unwrap();
    let turn = runtime
        .root
        .target
        .actor()
        .unwrap()
        .snapshot()
        .active_turn
        .unwrap();
    drop(user_tx);
    smol::block_on(dispatcher).unwrap();
    smol::block_on(runtime.close()).unwrap();
    drop(runtime);
    drop(session);

    let id = id.to_string();
    let mut resume_args = vec!["makima", "-c", &id];
    if let Some(mode) = resume_mode {
        resume_args.extend(["--permission-mode", mode.as_str()]);
    }
    if yolo {
        resume_args.push("--yolo");
    }
    let (resumed, output) = launch(Cli::parse_from(resume_args));
    if resume_mode == Some(PermissionMode::BypassPermissions) {
        let error = resumed
            .err()
            .expect("conflicting permission mode must fail");
        assert!(error.to_string().contains(CONTINUING_PERMISSION_MODE));
        assert!(output.is_empty());
        assert!(requests.is_empty());
        return;
    }

    let resumed = resumed.unwrap();
    let runtime = resumed.current();
    let read =
        || -> Value { serde_json::from_str(&output.recv_timeout(HANG_GUARD).unwrap()).unwrap() };
    let init = read();
    assert_eq!(init["type"], "system");
    assert_eq!(init["subtype"], "init");
    assert_eq!(init["permissionMode"], startup_mode);
    assert!(runtime.handle.continuing_root().contains(&turn));
    requests.recv_timeout(HANG_GUARD).unwrap();
    assert_eq!(
        runtime.handle.permissions.persisted_yolo(),
        save_default.then_some(false)
    );
    assert!(!runtime.handle.permissions.is_yolo());
    release.send(()).unwrap();
    loop {
        let message = read();
        if message["type"] == "result" {
            assert_eq!(message["is_error"], false);
            assert_eq!(message["result"], SDK_GATED_REPLY);
            break;
        }
    }
    smol::block_on(runtime.close()).unwrap();
}

/// A turn that goes on after a restart with its answer already saved asks for
/// nothing, so no message carries that answer. The result still does.
#[test]
fn a_continued_turn_reports_its_saved_answer() {
    let directory = tempfile::tempdir().unwrap();
    let cwd = directory.path();
    let storage = StateDir::from_path(cwd.to_path_buf());
    let root_id = AgentId::generate();
    let turn = TurnId::generate();
    let mut saved = StoredSession::new(model_id(RESET_MODEL), &cwd.to_string_lossy());
    saved.bind_root_id(root_id).unwrap();
    saved.push_message(Message::user(SDK_ROOT_PROMPT.into()));
    saved.push_message(Message {
        role: Role::Assistant,
        content: vec![ContentBlock::Text {
            text: SDK_ROOT_RESPONSE.into(),
        }],
        ..Default::default()
    });
    saved.meta.conversation = Some(ConversationState {
        sent: Some(1),
        ..ConversationState::fresh(None)
    });
    for change in [
        StateChange::Admitted {
            turn,
            origin: StoredTurnOrigin::User,
        },
        StateChange::TurnInput {
            turn,
            input: None,
            promoted: None,
            preambles: Vec::new(),
            after_message: None,
            policy_generation: None,
        },
    ] {
        saved.push_state(StoredStateRecord {
            seq: saved.next_state_seq(),
            agent: Some(root_id),
            generation: 0,
            change,
        });
    }
    saved.save(&storage).unwrap();

    let (entered, requests) = flume::unbounded();
    let (_release, released) = flume::unbounded();
    let (out_tx, out_rx) = flume::unbounded();
    let mut params = reset_sdk_params(cwd.to_path_buf());
    params.cli = Cli::parse_from(["makima", "-c", &saved.id.to_string()]);
    params.providers = Arc::new(ProviderRegistry::new(
        vec![RegisteredProvider {
            id: RESET_PROVIDER.into(),
            display_name: RESET_PROVIDER.into(),
            models: vec![ModelInfo::id_only(params.model.id.id.to_string())],
            backend: Arc::new(GatedSdkBackend(Arc::new(GatedProvider {
                entered,
                release: released,
            }))),
            auth: Default::default(),
            docs: None,
        }],
        ModelTiers::default(),
    ));
    let session = SdkSession::new(params, storage, out_tx).unwrap();
    let result = loop {
        let line = out_rx.recv_timeout(HANG_GUARD).unwrap();
        let message: Value = serde_json::from_str(&line).unwrap();
        if message["type"] == "result" {
            break message;
        }
    };
    assert_eq!(result["is_error"], false);
    assert_eq!(result["result"], SDK_ROOT_RESPONSE);
    assert!(requests.is_empty());
    smol::block_on(session.current().close()).unwrap();
}

#[test]
fn protocol_interrupt_cancels_continuing_root_before_any_prompt() {
    use clap::Parser;
    use makima_agent::TurnCancellationReason;

    const INTERRUPT_ID: &str = "stop-restored-turn";
    let directory = tempfile::tempdir().unwrap();
    let cwd = directory.path();
    let storage = StateDir::from_path(cwd.to_path_buf());
    let root_id = AgentId::generate();
    let turn = TurnId::generate();
    let mut saved = StoredSession::new(model_id(RESET_MODEL), &cwd.to_string_lossy());
    saved.bind_root_id(root_id).unwrap();
    saved.push_message(Message::user(SDK_ROOT_PROMPT.into()));
    saved.push_state(StoredStateRecord {
        seq: 2,
        agent: Some(root_id),
        generation: 0,
        change: StateChange::Admitted {
            turn,
            origin: StoredTurnOrigin::User,
        },
    });
    saved.push_state(StoredStateRecord {
        seq: 3,
        agent: Some(root_id),
        generation: 0,
        change: StateChange::BackgroundCall {
            id: MakimaId::generate(),
            op: StoredCallOp::Moved {
                call: StoredCall {
                    tool_use_id: SDK_ROOT_PROMPT.into(),
                    tool: SDK_ROOT_PROMPT.into(),
                    summary: SDK_ROOT_PROMPT.into(),
                },
            },
        },
    });
    saved.save(&storage).unwrap();

    let (entered, requests) = flume::unbounded();
    let (release, released) = flume::unbounded();
    let (out_tx, out_rx) = flume::unbounded();
    let mut params = reset_sdk_params(cwd.to_path_buf());
    params.cli = Cli::parse_from(["makima", "-c", &saved.id.to_string()]);
    params.providers = Arc::new(ProviderRegistry::new(
        vec![RegisteredProvider {
            id: RESET_PROVIDER.into(),
            display_name: RESET_PROVIDER.into(),
            models: vec![ModelInfo::id_only(params.model.id.id.to_string())],
            backend: Arc::new(GatedSdkBackend(Arc::new(GatedProvider {
                entered,
                release: released,
            }))),
            auth: Default::default(),
            docs: None,
        }],
        ModelTiers::default(),
    ));
    let session = SdkSession::new(params, storage, out_tx).unwrap();
    let runtime = session.current();
    let (user_tx, dispatcher) = session.spawn_dispatcher(&StopRequest::default());
    let send = |message| {
        assert!(
            handle_sdk_message(&session, &user_tx, serde_json::from_value(message).unwrap())
                .unwrap()
        );
    };
    let read =
        || -> Value { serde_json::from_str(&out_rx.recv_timeout(HANG_GUARD).unwrap()).unwrap() };
    assert_eq!(read()["subtype"], "init");
    let notice = read();
    assert_eq!(notice["subtype"], "warning");
    assert_eq!(
        notice["message"],
        makima_agent::session::recovery::continuation_notice(1, 1).unwrap()
    );
    requests.recv_timeout(HANG_GUARD).unwrap();
    let ticket = runtime.root.target.turn_ticket(turn).unwrap();

    send(serde_json::json!({
        "type": "control_request",
        "request_id": INTERRUPT_ID,
        "request": {"subtype": "interrupt"},
    }));
    let mut acknowledged = false;
    let mut stopped = false;
    while !acknowledged || !stopped {
        let message = read();
        match message["type"].as_str() {
            Some("control_response") => {
                assert_eq!(message["response"]["request_id"], INTERRUPT_ID);
                assert_eq!(message["response"]["subtype"], "success");
                acknowledged = true;
            }
            Some("result") => {
                assert_eq!(message["is_error"], true);
                stopped = true;
            }
            _ => {}
        }
    }
    assert!(matches!(
        smol::block_on(ticket.wait_result()).outcome,
        TurnOutcome::Cancelled {
            reason: TurnCancellationReason::User,
            ..
        }
    ));

    send(serde_json::json!({"type": "user", "message": {"content": SDK_CHILD_PROMPT}}));
    requests.recv_timeout(HANG_GUARD).unwrap();
    release.send(()).unwrap();
    loop {
        let message = read();
        if message["type"] == "result" {
            assert_eq!(message["is_error"], false);
            assert_eq!(message["result"], SDK_GATED_REPLY);
            break;
        }
    }
    drop(user_tx);
    smol::block_on(dispatcher).unwrap();
    smol::block_on(runtime.close()).unwrap();
}

/// One request, for the test to answer in its own time.
struct AnsweredRequest {
    messages: Vec<Message>,
    answer: Sender<&'static str>,
}

struct AnsweredProvider(Sender<AnsweredRequest>);

impl Provider for AnsweredProvider {
    fn stream_message<'a>(
        &'a self,
        _: &'a Model,
        messages: &'a [Message],
        _: &'a str,
        _: &'a Value,
        _: &'a Sender<ProviderEvent>,
        _: ModelSettings,
        _: Option<&'a SessionRef>,
        _invocation: &'a Invocation,
        _delivery: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
        Box::pin(async move {
            let (answer, answered) = flume::bounded(1);
            self.0
                .send(AnsweredRequest {
                    messages: messages.to_vec(),
                    answer,
                })
                .unwrap();
            let text = answered.recv_async().await.unwrap();
            Ok(StreamResponse {
                message: assistant_text(text),
                usage: BTW_RESPONSE_USAGE,
                stop_reason: Some(StopReason::EndTurn),
            })
        })
    }
}

fn assistant_text(text: &str) -> Message {
    Message {
        role: Role::Assistant,
        content: vec![ContentBlock::Text { text: text.into() }],
        ..Default::default()
    }
}

const BTW_RESPONSE_USAGE: TokenUsage = TokenUsage {
    input: 5,
    output: 3,
    cache_creation: 0,
    cache_read: 0,
};

/// An SDK session with the bundled `/btw`, whose root turn on
/// {SDK_ROOT_PROMPT} waits for the provider's answer.
struct BtwSession {
    session: Arc<SdkSession>,
    user_tx: Sender<UserInput>,
    dispatcher: smol::Task<Result<()>>,
    requests: Receiver<AnsweredRequest>,
    turn: AnsweredRequest,
    out_rx: Receiver<String>,
    _host: PluginHost,
}

impl BtwSession {
    fn open(state: &StateDir) -> Self {
        let mut host = PluginHost::new(BUNDLE, Arc::clone(ToolRegistry::global())).unwrap();
        host.load_builtin("btw");
        let (requests_tx, requests) = flume::unbounded();
        let (out_tx, out_rx) = flume::unbounded();
        let mut params = reset_sdk_params(state.path().to_path_buf());
        params.command_registry = host.command_registry();
        params.lua_handle = host.event_handle();
        params.providers = Arc::new(ProviderRegistry::new(
            vec![RegisteredProvider {
                id: RESET_PROVIDER.into(),
                display_name: RESET_PROVIDER.into(),
                models: vec![ModelInfo {
                    supports_vision: Some(true),
                    ..ModelInfo::id_only(params.model.id.id.to_string())
                }],
                backend: Arc::new(GatedSdkBackend(Arc::new(AnsweredProvider(requests_tx)))),
                auth: Default::default(),
                docs: None,
            }],
            ModelTiers::default(),
        ));
        params.model = params.providers.model(&params.model.id).unwrap();
        let session = SdkSession::new(params, state.clone(), out_tx).unwrap();
        host.wait_for_worker_barrier_for_test();
        let (user_tx, dispatcher) = session.spawn_dispatcher(&StopRequest::default());
        send_user(&session, &user_tx, serde_json::json!(SDK_ROOT_PROMPT));
        let turn = requests.recv_timeout(HANG_GUARD).unwrap();
        Self {
            session,
            user_tx,
            dispatcher,
            requests,
            turn,
            out_rx,
            _host: host,
        }
    }

    fn user(&self, content: Value) {
        send_user(&self.session, &self.user_tx, content);
    }

    fn request(&self) -> AnsweredRequest {
        self.requests.recv_timeout(HANG_GUARD).unwrap()
    }

    fn next_result(&self) -> Value {
        loop {
            let line = self.out_rx.recv_timeout(HANG_GUARD).unwrap();
            let message: Value = serde_json::from_str(&line).unwrap();
            if message["type"] == "result" {
                return message;
            }
        }
    }

    fn close(self) -> MakimaId {
        let session_id = self.session.current().handle.session_id.id();
        drop(self.user_tx);
        smol::block_on(self.dispatcher).unwrap();
        smol::block_on(self.session.current().close()).unwrap();
        session_id
    }
}

fn send_user(session: &Arc<SdkSession>, user_tx: &Sender<UserInput>, content: Value) {
    let message = serde_json::json!({"type": "user", "message": {"content": content}});
    assert!(
        handle_sdk_message(session, user_tx, serde_json::from_value(message).unwrap()).unwrap()
    );
}

/// The answer to `/btw` is the result of its own prompt, while the root's
/// turn goes on. The conversation never hears of it, on disk either.
#[test]
fn btw_answers_with_an_image_during_a_turn() {
    const QUESTION: &str = "what does this show?";
    const ANSWER: &str = "a failing check";
    let directory = tempfile::tempdir().unwrap();
    let state = StateDir::from_path(directory.path().to_path_buf());
    let session = BtwSession::open(&state);
    session.user(serde_json::json!([
        {"type": "text", "text": format!("/btw {QUESTION}")},
        {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": TINY_PNG}},
    ]));
    let btw = session.request();
    let (question, conversation) = btw.messages.split_last().unwrap();
    assert_eq!(conversation, session.turn.messages);
    assert!(matches!(
        question.content.as_slice(),
        [ContentBlock::Image { source }, ContentBlock::Text { text }]
            if source.data.as_ref() == TINY_PNG && text.ends_with(QUESTION)
    ));
    btw.answer.send(ANSWER).unwrap();
    let result = session.next_result();
    assert_eq!(result["subtype"], "success");
    assert_eq!(result["result"], ANSWER);
    assert_eq!(result["num_turns"], 0);
    assert_eq!(result["usage"]["input_tokens"], 0);

    session.turn.answer.send(SDK_ROOT_RESPONSE).unwrap();
    let result = session.next_result();
    assert_eq!(result["result"], SDK_ROOT_RESPONSE);
    assert_eq!(result["usage"]["input_tokens"], BTW_RESPONSE_USAGE.input);
    let sent = session.turn.messages.clone();
    let saved = StoredSession::load(session.close(), &state).unwrap();
    assert_eq!(
        saved.messages(),
        [sent, vec![assistant_text(SDK_ROOT_RESPONSE)]].concat()
    );
    assert_eq!(saved.latest_state().unwrap().agents.len(), 1);
    assert_eq!(saved.token_usage.input, 2 * BTW_RESPONSE_USAGE.input);
}

#[test]
fn btw_runs_one_at_a_time_and_an_interrupt_cancels_it_with_the_turn() {
    const QUESTION: &str = "/btw explain this";
    let directory = tempfile::tempdir().unwrap();
    let session = BtwSession::open(&StateDir::from_path(directory.path().to_path_buf()));
    session.user(serde_json::json!(QUESTION));
    let btw = session.request();
    session.user(serde_json::json!(QUESTION));
    assert_eq!(session.next_result()["result"], WORK_ACTIVE);

    let interrupt = serde_json::json!({
        "type": "control_request",
        "request_id": "stop-turn-and-question",
        "request": {"subtype": "interrupt"},
    });
    assert!(
        handle_sdk_message(
            &session.session,
            &session.user_tx,
            serde_json::from_value(interrupt).unwrap()
        )
        .unwrap()
    );
    let cancelled = [session.next_result(), session.next_result()];
    assert!(cancelled.iter().all(|result| result["is_error"] == true));
    assert!(
        cancelled
            .iter()
            .any(|result| result["result"] == OPERATION_CANCELLED)
    );
    assert!(session.session.current().shared.lock_unpoisoned().idle());
    poll_until("the question's request to end", || {
        btw.answer.is_disconnected().then_some(())
    });
    session.close();
}

#[test]
fn interrupt_cancels_only_the_admitted_turn() {
    let session = pending_sdk_session();
    cancel_sdk_work(&session.shared);
    assert_eq!(session.next_result()["is_error"], true);
    assert!(session.shared.lock_unpoisoned().work.is_empty());
    session.admit();
    let results = session.end_input();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0]["is_error"], false);
}

/// A message the actor refuses for its size is reported as an error; the
/// session goes on, so it is not read as the session having ended.
#[test]
fn refused_message_is_an_error_not_the_end() {
    let session = pending_sdk_session();
    let input = AgentInput::new(
        "a".repeat(makima_agent::actor::MAX_PENDING_INSTRUCTION_BYTES + 1),
        Vec::new(),
    );
    assert_eq!(
        smol::block_on(admit_sdk_turn(&session.shared, &session.handle, input)),
        Err(makima_agent::ActorError::InstructionOverflow.to_string())
    );
    let results = session.end_input();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0]["is_error"], false);
}

#[test]
fn local_operations_run_one_at_a_time() {
    let shared = Mutex::new(Shared::new());
    let first = begin_sdk_operation(&shared, LocalOperation::Compaction, local_work()).unwrap();
    assert_eq!(
        begin_sdk_operation(&shared, LocalOperation::Compaction, local_work()),
        Err(WORK_ACTIVE)
    );
    end_sdk_operation(&shared, first);
    assert!(begin_sdk_operation(&shared, LocalOperation::Compaction, local_work()).is_ok());
}

/// An operation an interrupt dropped that ends late leaves the work
/// begun since in place, so the next interrupt still cancels it.
#[test]
fn late_operation_end_keeps_later_work() {
    let shared = Mutex::new(Shared::new());
    let interrupted =
        begin_sdk_operation(&shared, LocalOperation::Compaction, local_work()).unwrap();
    cancel_sdk_work(&shared);
    let (trigger, later) = CancelToken::new();
    let current = begin_sdk_operation(&shared, LocalOperation::Compaction, trigger).unwrap();
    end_sdk_operation(&shared, interrupted);
    assert!(shared.lock_unpoisoned().local.is_some());
    cancel_sdk_work(&shared);
    assert!(later.is_cancelled());
    end_sdk_operation(&shared, current);
    assert!(shared.lock_unpoisoned().idle());
}

fn local_work() -> CancelTrigger {
    CancelToken::new().0
}

fn test_permissions() -> PermissionManager {
    PermissionManager::new(
        PermissionsConfig::default(),
        PathBuf::from("/project"),
        ProjectConfig::for_project(std::path::Path::new("/project")),
        Arc::default(),
    )
}

/// A coordinator on {STARTUP_MODEL} with no actor bound to it.
fn unbound_coordinator(
    session_id: MakimaId,
) -> makima_agent::session::coordinator::SessionCoordinatorHandle {
    makima_agent::session::coordinator::SessionCoordinatorHandle::register(
        makima_agent::session::coordinator::SessionCoordinatorParams {
            session_id,
            catalog: Default::default(),
            definitions: makima_agent::session::coordinator::builtin_option_definitions(
                &model_id(STARTUP_MODEL),
                [model_id(STARTUP_MODEL)],
                false,
                false,
                false,
                makima_agent::ThinkingConfig::Off,
            ),
            persisted_options: Default::default(),
            model_policy: Arc::default(),
            checkpoint: makima_storage::checkpoint::ClaimingWriter::accept_all(),
            mailbox: makima_agent::SessionMailbox::new(session_id),
        },
    )
    .unwrap()
}

fn registration(
    name: &str,
    outcome: impl Fn() -> CommandOutcome + Send + Sync + 'static,
) -> makima_commands::Registration {
    makima_commands::Registration {
        spec: makima_commands::CommandSpec {
            name: Arc::from(name),
            aliases: Arc::from([]),
            arguments: makima_commands::CommandArguments::raw(false),
            docs: makima_commands::CommandDocs {
                summary: Arc::from(format!("{name} description")),
                argument_hint: Some(Arc::from("<arg>")),
            },
            required_capabilities: TargetCapabilities::default(),
        },
        behavior: Arc::new(OutcomeBehavior(outcome)),
        argument_completions: Vec::new(),
    }
}

const PINNED_COMMAND: &str = "/pinned";
const HANDLER_ERR: &str = "the handler gave up";
const PINNED_DEPTH: u8 = 3;
const OTHER_CWD: &str = "/elsewhere";
const THIS_CWD: &str = "/here";
/// A pid no live process on this machine has.
const FAKE_PID: u32 = u32::MAX - 1;

#[test]
fn sdk_resolve_session_rejects_session_from_other_cwd() {
    use clap::Parser;
    use tempfile::tempdir;

    let tmp = tempdir().unwrap();
    let storage = StateDir::from_path(tmp.path().to_path_buf());
    let mut session = StoredSession::new(model_id(STARTUP_MODEL), OTHER_CWD);
    session.save(&storage).unwrap();
    let id = session.id.to_string();
    for flags in [vec!["-c".to_string()], vec!["--session-id".to_string()]] {
        let mut args = vec!["makima".to_string()];
        args.extend(flags);
        args.push(id.clone());
        let cli = Cli::parse_from(args.iter().map(String::as_str));
        let err = open_test_session(&cli, THIS_CWD, &storage)
            .map(|_| ())
            .expect_err("a session stored under another cwd must be rejected");
        assert!(err.to_string().contains(OTHER_CWD));
    }
}

#[test_case(false, false; "explicit_fresh_destination")]
#[test_case(false, true; "explicit_existing_destination")]
#[test_case(true, false; "latest_fresh_destination")]
#[test_case(true, true; "latest_existing_destination")]
fn sdk_resolve_session_rejects_conflicting_destination(latest: bool, existing: bool) {
    use clap::Parser;

    let tmp = tempfile::tempdir().unwrap();
    let storage = StateDir::from_path(tmp.path().to_path_buf());
    let mut source = StoredSession::new(model_id(STARTUP_MODEL), THIS_CWD);
    source.push_message(Message::user(SDK_ROOT_PROMPT.into()));
    source.save(&storage).unwrap();
    let mut destination = StoredSession::new(model_id(STARTUP_MODEL), OTHER_CWD);
    if existing {
        destination.save(&storage).unwrap();
    }
    let source_bytes = stored_journal(&storage, source.id).unwrap();
    let destination_bytes = stored_journal(&storage, destination.id).ok();
    let mut args = vec!["makima".to_owned()];
    if latest {
        args.push("-l".to_owned());
    } else {
        args.extend(["-c".to_owned(), source.id.to_string()]);
    }
    args.extend(["--session-id".to_owned(), destination.id.to_string()]);
    let cli = Cli::parse_from(args);
    let error = open_test_session(&cli, THIS_CWD, &storage)
        .map(|_| ())
        .unwrap_err();
    assert_eq!(error.to_string(), SESSION_ID_CONFLICT);
    assert_eq!(stored_journal(&storage, source.id).unwrap(), source_bytes);
    assert_eq!(
        stored_journal(&storage, destination.id).ok(),
        destination_bytes
    );
}

#[test]
fn sdk_fork_rejects_existing_destination() {
    use clap::Parser;

    let tmp = tempfile::tempdir().unwrap();
    let storage = StateDir::from_path(tmp.path().to_path_buf());
    let mut source = StoredSession::new(model_id(STARTUP_MODEL), THIS_CWD);
    source.save(&storage).unwrap();
    let mut destination = StoredSession::new(model_id(RESTORED_MODEL), THIS_CWD);
    destination.save(&storage).unwrap();
    let before = stored_journal(&storage, destination.id).unwrap();
    let cli = Cli::parse_from([
        "makima",
        "-c",
        &source.id.to_string(),
        "--fork-session",
        "--session-id",
        &destination.id.to_string(),
    ]);
    let error = open_test_session(&cli, THIS_CWD, &storage)
        .map(|_| ())
        .unwrap_err();
    assert_eq!(error.to_string(), FORK_DESTINATION_EXISTS);
    assert_eq!(stored_journal(&storage, destination.id).unwrap(), before);
}

#[test_case("-c"; "valued_continue")]
#[test_case("--session-id"; "pinned_id")]
#[test_case("-l"; "last")]
fn sdk_open_rejects_session_open_elsewhere(flag: &str) {
    use clap::Parser;
    use tempfile::tempdir;

    let tmp = tempdir().unwrap();
    let storage = StateDir::from_path(tmp.path().to_path_buf());
    let mut session = StoredSession::new(model_id(STARTUP_MODEL), THIS_CWD);
    session.save(&storage).unwrap();

    let mut args = vec!["makima".to_string()];
    args.push(flag.to_string());
    if flag != "-l" {
        args.push(session.id.to_string());
    }
    let cli = Cli::parse_from(args.iter().map(String::as_str));

    let resolved = open_test_session(&cli, THIS_CWD, &storage).expect("an unlocked session loads");
    assert!(resolved.resumed);
    assert_eq!(resolved.session.id, session.id);
    drop(resolved);

    storage
        .store()
        .unwrap()
        .claim(&session.id.to_string(), FAKE_PID, None)
        .unwrap()
        .unwrap();
    let err = open_test_session(&cli, THIS_CWD, &storage)
        .map(|_| ())
        .expect_err("a session locked by another instance must be rejected");
    assert!(err.to_string().contains(session_lock::OPEN_ELSEWHERE_MSG));
}

#[test_case(false, false, false; "v3_resume")]
#[test_case(true, false, false; "v3_fork")]
#[test_case(false, true, false; "v2_resume")]
#[test_case(true, true, false; "v2_fork")]
#[test_case(false, false, true; "v3_latest_resume")]
#[test_case(true, false, true; "v3_latest_fork")]
fn sdk_restoration_preserves_compacted_history(fork: bool, legacy: bool, latest: bool) {
    use clap::Parser;
    use makima_domain::conversation::ConversationLink;
    let tmp = tempfile::tempdir().unwrap();
    let storage = StateDir::from_path(tmp.path().to_path_buf());
    const STORED_CONVERSATION: &str = "stored-conversation";
    const STORED_SENT: usize = 2;
    const NO_SPAWN_SPEC: &str = "legacy child has no stored spawn specification";
    let cwd = tmp.path().to_string_lossy();
    let mut session = StoredSession::new(model_id(STARTUP_MODEL), &cwd);
    session.adopt_history(&HistorySnapshot::new(vec![
        Message::user("first".into()),
        Message::user("second".into()),
        Message::user("third".into()),
    ]));
    let root_id = AgentId::generate();
    session.bind_root_id(root_id).unwrap();
    let seq = session.next_state_seq();
    session.push_agent_revision(
        seq,
        StoredAgentRecord {
            id: AgentId::generate(),
            parent: Some(root_id),
            depth: 1,
            transcript_key: SDK_NESTED_TOOL.into(),
            lifecycle: StoredAgentLifecycle::Closed,
            ancestry_unknown: true,
            label: Some(SDK_NESTED_TOOL.into()),
            spawned_by_tool_use_id: Some(SDK_NESTED_TOOL.into()),
            spec: None,
            restorable: Err(NO_SPAWN_SPEC.into()),
            usage: Default::default(),
            created_seq: seq,
            updated_seq: seq,
            legacy: true,
        },
    );
    let mut compacted = session.history_snapshot();
    compacted.compacted = true;
    compacted.conversation = Some(ConversationState {
        sent: Some(STORED_SENT),
        ..ConversationState::new(STORED_CONVERSATION.into())
    });
    session.adopt_history(&compacted);
    session.save(&storage).unwrap();
    if legacy {
        let header = serde_json::json!({
            "t": "header", "v": LEGACY_LOG_VERSION, "id": session.id,
            "model": STARTUP_MODEL, "cwd": cwd, "created_at": 1,
        });
        let mut records = vec![header];
        records.extend(session.messages().iter().enumerate().map(|(index, message)| {
            serde_json::json!({"t": "msg", "id": session.message_id(index).unwrap(), "d": message})
        }));
        let mut meta = serde_json::to_value(&session.meta).unwrap();
        let meta = meta.as_object_mut().unwrap();
        meta.insert("t".into(), Value::from("meta"));
        meta.insert("title".into(), Value::from(session.title.clone()));
        meta.insert(
            "token_usage".into(),
            serde_json::to_value(session.token_usage).unwrap(),
        );
        meta.insert("updated_at".into(), Value::from(2));
        meta.insert(
            "subagents".into(),
            serde_json::json!([{
                "tool_use_id": SDK_NESTED_TOOL, "name": SDK_NESTED_TOOL,
            }]),
        );
        records.push(Value::Object(meta.clone()));
        replace_stored_journal(&storage, &session, LEGACY_LOG_VERSION, &records);
    }
    let source_bytes = stored_journal(&storage, session.id).unwrap();
    let source_anchor = StoredSession::load(session.id, &storage)
        .unwrap()
        .last_message_id();
    let mut args = if latest {
        vec!["makima".to_owned(), "-l".to_owned()]
    } else {
        vec!["makima".to_owned(), "-c".to_owned(), session.id.to_string()]
    };
    if fork {
        args.push("--fork-session".to_owned());
    }
    let cli = Cli::parse_from(args);
    let opening = open_test_session(&cli, &cwd, &storage).unwrap();
    assert_eq!(opening.resumed, !fork);
    let opened_history = opening.session.history_snapshot();
    assert!(opened_history.compacted);
    let history = makima_agent::agent::History::restored_snapshot(opened_history.clone());
    assert_eq!(
        history.conversation_id().as_ref() == STORED_CONVERSATION,
        !fork
    );
    let link = fork.then(|| ConversationLink {
        id: STORED_CONVERSATION.into(),
        relation: ConversationRelation::Branches,
        shared: STORED_SENT,
        cancelled: false,
    });
    assert_eq!(history.conversation().previous, link);
    let expected_root = opening.session.root_agent_id();
    if !legacy && !fork {
        assert_eq!(expected_root, session.root_agent_id());
    }
    let parent = opening.session.parent().cloned();
    assert_eq!(
        parent.as_ref().map(|parent| parent.session),
        fork.then_some(session.id)
    );
    assert_eq!(
        parent.as_ref().map(|parent| parent.message),
        fork.then_some(source_anchor)
    );
    assert_eq!(
        serde_json::to_value(opened_history.messages.as_ref()).unwrap(),
        serde_json::to_value(session.history_snapshot().messages.as_ref()).unwrap()
    );
    smol::block_on(async {
        let (entered, entering) = flume::unbounded();
        let (_release, released) = flume::unbounded();
        let provider: Arc<dyn Provider> = Arc::new(GatedProvider {
            entered,
            release: released,
        });
        let mut params = idle_params();
        params.initial_wd = tmp.path().to_path_buf();
        params.session_id = Some(SessionRef::from(opening.session.id));
        params.model = opening.model.clone();
        let (writer, lease, recovered) = opening.recover(&storage, &params.modes).await.unwrap();
        params.root_id = recovered.session().root_agent_id();
        params.journal = Some(recovered.journal());
        let recovered_history = recovered.session().history_snapshot();
        let handle = headless::spawn_interactive_with_binding(
            params,
            Box::new(move |model| {
                Box::pin(async move { Ok(PreparedProvider { model, provider }) })
            }),
            Some(recovered_history.clone()),
            None,
        );
        let root = handle.initialized_root().await.unwrap();
        if fork {
            assert_ne!(root.id(), session.root_agent_id().unwrap());
            assert_ne!(handle.session_id.id(), session.id);
        } else {
            assert_eq!(Some(root.id()), expected_root);
        }
        writer.bind_journal(handle.manager.journal()).await.unwrap();
        let coordinator = SessionCoordinatorHandle::register(
            makima_agent::session::coordinator::SessionCoordinatorParams {
                session_id: handle.session_id.id(),
                catalog: Default::default(),
                definitions: makima_agent::session::coordinator::builtin_option_definitions(
                    &model_id(STARTUP_MODEL),
                    [model_id(STARTUP_MODEL)],
                    false,
                    false,
                    false,
                    makima_agent::ThinkingConfig::Off,
                ),
                persisted_options: Default::default(),
                model_policy: Arc::default(),
                checkpoint: writer.clone(),
                mailbox: handle.mailbox.clone(),
            },
        )
        .unwrap();
        coordinator
            .bind_permissions(Arc::clone(&handle.permissions))
            .unwrap();
        coordinator
            .bind_actor(
                root.clone(),
                headless::default_model_preparer(Arc::default()),
                Arc::new(|_| {}),
            )
            .unwrap();
        let source = root
            .actor()
            .unwrap()
            .prepare_idle()
            .unwrap()
            .source_snapshot()
            .unwrap();
        assert_eq!(source.history.epoch, recovered_history.epoch);
        assert_eq!(source.history.compacted, opened_history.compacted);
        assert_eq!(source.history.conversation, opened_history.conversation);
        assert_eq!(source.history.messages, opened_history.messages);
        headless::checkpoint_startup_config(&root, &coordinator)
            .await
            .unwrap();
        let saved = StoredSession::load(handle.session_id.id(), &storage).unwrap();
        assert_eq!(saved.messages(), source.history.messages.as_ref());
        assert_eq!(
            saved.history_snapshot().conversation,
            source.history.conversation
        );
        assert_eq!(saved.root_agent_id(), Some(root.id()));
        let resumed_cli = Cli::parse_from(["makima", "-c", &saved.id.to_string()]);
        assert_eq!(saved.parent(), parent.as_ref());
        assert!(saved.history_snapshot().compacted);
        assert_eq!(saved.messages().len(), session.messages().len());
        if legacy && !fork {
            let child_ids: Vec<_> = handle
                .manager
                .journal()
                .snapshot()
                .agent_revisions
                .iter()
                .filter_map(|(_, record)| record.parent.is_some().then_some(record.id))
                .collect();
            assert!(!child_ids.is_empty());
            assert!(child_ids.iter().all(|id| saved.agents().contains_key(id)));
        }
        if fork {
            assert_eq!(stored_journal(&storage, session.id).unwrap(), source_bytes);
        }
        assert!(entering.is_empty());
        handle.task.cancel().await;
        coordinator.close().await.unwrap();
        drop(lease);
        let resumed = open_test_session(&resumed_cli, &cwd, &storage).unwrap();
        assert_eq!(resumed.session.root_agent_id(), Some(root.id()));
    });
}

#[test]
fn sdk_commands_projection_includes_shared_producers_and_session_builtins() {
    let registry = CommandRegistry::new();
    let plugin = registry.create_producer(makima_commands::ProducerPrecedence::Plugin);
    plugin
        .replace(vec![registration("/lua", || CommandOutcome::Completed)])
        .unwrap();
    let mcp = registry.create_producer(makima_commands::ProducerPrecedence::Mcp);
    let mut prompt = registration("/mcp:prompt", || CommandOutcome::Completed);
    prompt.spec.required_capabilities =
        TargetCapabilities::from_capability(TargetCapability::AgentTurns);
    mcp.replace(vec![prompt]).unwrap();
    let commands = sdk_commands(registry);

    assert_eq!(
        commands.slash_commands(),
        [
            "lua",
            "mcp:prompt",
            "compact",
            "new",
            "clear",
            "model",
            "cd",
            "yolo",
            "fast",
            "workflow",
            "reload-context"
        ]
    );
    assert!(matches!(
        smol::block_on(commands.dispatch_input("/mcp:prompt", &[])),
        InputDispatch::Dispatched(CommandOutcome::Completed)
    ));
    let projection = commands.projection();
    assert_eq!(projection[0]["description"], "/lua description");
    assert_eq!(projection[0]["argumentHint"], "<arg>");
}

struct RecordingSdkProvider {
    requests: Sender<(String, ModelSettings)>,
    grandchild_entered: Sender<()>,
    grandchild_release: Receiver<()>,
}

impl Provider for RecordingSdkProvider {
    fn stream_message<'a>(
        &'a self,
        model: &'a Model,
        messages: &'a [Message],
        _: &'a str,
        _: &'a Value,
        events: &'a Sender<ProviderEvent>,
        options: ModelSettings,
        _: Option<&'a SessionRef>,
        _invocation: &'a Invocation,
        _delivery: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
        Box::pin(async move {
            self.requests.send((model.id.to_string(), options)).unwrap();
            let prompt = messages
                .iter()
                .flat_map(|message| &message.content)
                .find_map(|block| match block {
                    ContentBlock::Text { text }
                        if [SDK_ROOT_PROMPT, SDK_CHILD_PROMPT, SDK_GRANDCHILD_PROMPT]
                            .contains(&text.as_str()) =>
                    {
                        Some(text.as_str())
                    }
                    _ => None,
                })
                .unwrap();
            let joined = messages
                .iter()
                .flat_map(|message| &message.content)
                .find_map(|block| match block {
                    ContentBlock::ToolResult {
                        content, is_error, ..
                    } => {
                        assert!(!is_error, "SDK nested tool failed: {content}");
                        Some(content.as_str())
                    }
                    _ => None,
                });
            let content = if prompt == SDK_GRANDCHILD_PROMPT {
                self.grandchild_entered.send_async(()).await.unwrap();
                self.grandchild_release.recv_async().await.unwrap();
                ContentBlock::Text {
                    text: SDK_GRANDCHILD_RESPONSE.into(),
                }
            } else if let Some(joined) = joined {
                let expected = if prompt == SDK_CHILD_PROMPT {
                    SDK_GRANDCHILD_RESPONSE
                } else {
                    SDK_CHILD_RESPONSE
                };
                assert!(joined.contains(expected), "missing joined result: {joined}");
                ContentBlock::Text {
                    text: if prompt == SDK_CHILD_PROMPT {
                        SDK_CHILD_RESPONSE
                    } else {
                        SDK_ROOT_RESPONSE
                    }
                    .into(),
                }
            } else {
                ContentBlock::ToolUse {
                    id: SDK_NESTED_TOOL.into(),
                    name: SDK_NESTED_TOOL.into(),
                    input: serde_json::json!({ "child": prompt == SDK_CHILD_PROMPT }),
                    thought_signature: None,
                }
            };
            let stop_reason = if let ContentBlock::Text { text } = &content {
                events
                    .send(ProviderEvent::TextDelta { text: text.clone() })
                    .unwrap();
                StopReason::EndTurn
            } else {
                StopReason::ToolUse
            };
            Ok(StreamResponse {
                message: Message {
                    role: Role::Assistant,
                    content: vec![content],
                    ..Default::default()
                },
                usage: SDK_NESTED_RESPONSE_USAGE,
                stop_reason: Some(stop_reason),
            })
        })
    }
}

fn commit_patch(
    services: &AgentOrchestration,
    target: &AgentRef,
    patch: ConfigPatch,
) -> makima_agent::actor::ConfigCommit {
    let change = async |_, _| {
        Ok((
            makima_agent::session::coordinator::publication_claim(),
            ConfigChange::Patch(patch),
        ))
    };
    smol::block_on(makima_lua::orchestration::commit_config_change(
        services, target, change,
    ))
    .unwrap()
}

#[test]
fn sdk_model_route_and_nested_task_use_managed_root() {
    use std::sync::Mutex as StdMutex;

    let state_dir = tempfile::tempdir().unwrap();
    let cwd = state_dir.path().to_path_buf();
    let (requests, received) = flume::unbounded();
    let (grandchild_entered, grandchild_gate) = flume::bounded(1);
    let (grandchild_release, grandchild_resume) = flume::bounded(1);
    let provider: Arc<dyn Provider> = Arc::new(RecordingSdkProvider {
        requests,
        grandchild_entered,
        grandchild_release: grandchild_resume,
    });
    let child_provider = Arc::clone(&provider);
    let (ui, notices) = makima_lua::test_support::RecordingUi::new();
    let host = makima_lua::PluginHost::with_session_provider_preparer(
        BUNDLE,
        Arc::clone(ToolRegistry::global()),
        Default::default(),
        true,
        Arc::new(makima_lua::test_support::InMemoryFs::new()),
        Some(cwd.clone()),
        Some(Arc::new(move |model| {
            Ok((model, Arc::clone(&child_provider)))
        })),
        makima_lua::ui_sink::HostUi::Sink(Box::new(ui)),
    )
    .unwrap();
    // The global registry outlives every test in this process, so a
    // fixed tool name would collide with the other test that loads the
    // bundled task plugin.
    let task_source = include_str!("../../plugins/task/init.lua")
        .replace("task_spawn", "sdk_task_spawn")
        .replace("task_wait", "sdk_task_wait")
        .replace("task_send", "sdk_task_send")
        .replace("task_despawn", "sdk_task_despawn");
    host.load_source("sdk_bundled_task", &task_source).unwrap();
    host.load_source(
        "sdk_command_spawn",
        &format!(
            r#"
        makima.api.register_command({{
            name = "/sdk_spawn", tui_only = false,
            handler = function(_, ctx)
                local root = assert(ctx:agent())
                local child = assert(makima.agent.spawn(ctx, {{ name = "SDK command child" }}))
                assert(child:close(ctx))
                local view, view_err = makima.fn.winsaveview()
                assert(view == nil and view_err == "{no_ui}", view_err)
                makima.notify("{SDK_COMMAND_DONE}")
            end,
        }})
    "#,
            no_ui = makima_lua::ui_sink::NO_UI_ERR
        ),
    )
    .unwrap();
    let startup = model_id(STARTUP_MODEL);
    host.load_source(PROMPTS_PLUGIN, PROMPTS_PLUGIN_SRC)
        .unwrap();
    host.load_source(SDK_NESTED_TOOL, &format!(r#"
        makima.api.register_tool({{
            name = "{SDK_NESTED_TOOL}", description = "Exercise nested SDK tasks",
            schema = {{ type = "object", properties = {{ child = {{ type = "boolean" }} }} }},
            audiences = {{ "main", "general_sub" }},
            permission = "run",
            permission_scopes = function(input)
                return {{ scopes = input.child and {{ "SDK child permission" }} or {{}}, force_prompt = true }}
            end,
            handler = function(input, ctx)
                if input.child then
                    local inherited = assert(ctx:model())
                    local child = assert(ctx:agent())
                    local selected = assert(child:set_model(ctx, {{ provider = "{startup_provider}", id = "{startup_id}", thinking = "off", fast = false }}))
                    assert(selected.provider == "{startup_provider}" and selected.id == "{startup_id}")
                    local configured = assert(child:config(ctx)).model
                    assert(configured.provider == "{startup_provider}" and configured.id == "{startup_id}")
                    local captured = assert(ctx:model())
                    assert(captured.provider == inherited.provider and captured.id == inherited.id)
                    assert(makima.json.encode(captured.thinking) == makima.json.encode(inherited.thinking))
                    assert(captured.fast == inherited.fast)
                end
                local prompt = input.child and "{SDK_GRANDCHILD_PROMPT}" or "{SDK_CHILD_PROMPT}"
                local spawned, err = makima.agent.call_tool(ctx, "sdk_task_spawn", {{
                    description = prompt, prompt = prompt, subagent_type = "general",
                }})
                assert(not err, err)
                local task = makima.json.decode(spawned)
                local joined, wait_err = makima.agent.call_tool(ctx, "sdk_task_wait", {{ task_id = task.task_id, turn_id = task.turn_id }})
                assert(not wait_err, wait_err)
                local result = makima.json.decode(joined)
                local expected = input.child and "{SDK_GRANDCHILD_RESPONSE}" or "{SDK_CHILD_RESPONSE}"
                assert(result.result.text == expected, joined)
                return result.result.text
            end,
        }})
    "#, startup_provider = startup.provider, startup_id = startup.id)).unwrap();
    let lua_handle = host.event_handle();
    let prepared_provider = Arc::clone(&provider);
    let thinking = makima_providers::ThinkingConfig::Off;
    let model = Model::from_id(model_id(STARTUP_MODEL));
    let defaults = session_defaults::resolve(
        SessionDefaults {
            fast: true,
            thinking: Some(
                makima_providers::ThinkingConfig::Effort(makima_providers::Effort::High).into(),
            ),
            ..Default::default()
        },
        &Prefs::default(),
        &SessionMeta {
            fast: true,
            thinking: Some(thinking.into()),
            ..Default::default()
        },
        false,
        &model,
    );
    let (binding, root_target) = makima_lua::orchestration::root_binding();
    let (discovered, late) = (
        FakeAuth::new(AuthState::Missing),
        FakeAuth::new(AuthState::Missing),
    );
    let logged_in = FakeAuth::new(AuthState::Configured);
    let specs = [
        (STARTUP_MODEL, &logged_in),
        (TARGET_MODEL, &logged_in),
        (SDK_DISCOVERED_MODEL, &discovered),
        (SDK_LATE_MODEL, &late),
    ]
    .map(|(spec, auth)| (model_id(spec), auth.clone()));
    let providers = Arc::new(unchecked_registry(
        specs
            .iter()
            .map(|(model, auth)| {
                let info = ModelInfo::id_only(model.id.to_string());
                (&*model.provider, auth.clone(), vec![info])
            })
            .collect(),
        ModelTiers::default(),
    ));
    smol::block_on(providers.check_auth(|| {}));
    let handle = headless::spawn_interactive_with_binding(
        InteractiveParams {
            config: AgentConfig {
                max_concurrent_agent_turns: 1,
                ..Default::default()
            },
            prompt_slots: lua_handle.prompt_slot_source(),
            profile: FrontendProfile::unattended(),
            defaults,
            state_dir: Some(cwd.clone()),
            answers: true,
            ..InteractiveParams::new(
                model,
                Arc::clone(&providers),
                Arc::default(),
                lua_handle.mode_registry(),
                ProjectConfig::for_project(&cwd),
                cwd.clone(),
            )
        },
        Box::new(move |model| {
            Box::pin(async move {
                Ok(PreparedProvider {
                    model,
                    provider: prepared_provider,
                })
            })
        }),
        None,
        Some(binding),
    );
    let agent = smol::block_on(handle.initialized_root()).unwrap();
    assert_eq!(
        agent.effective_config().unwrap().unwrap().settings.thinking,
        thinking
    );
    host.wait_for_worker_barrier_for_test();
    let checkpointed = Arc::new(StdMutex::new(Vec::new()));
    let checkpointed_clone = Arc::clone(&checkpointed);
    let id = handle.session_id.id();
    let (terminal_started, terminal_gate) = flume::bounded(1);
    let (terminal_release, terminal_resume) = flume::bounded(1);
    let checkpoint: Arc<dyn CheckpointWriter<SessionCheckpoint>> = Arc::new(
        move |request: makima_storage::checkpoint::CheckpointRequest<
            makima_agent::session::coordinator::SessionCheckpoint,
        >| {
            let checkpointed = Arc::clone(&checkpointed_clone);

            Box::pin(async move {
                let ack = makima_storage::checkpoint::CheckpointAck::for_request(&request);
                checkpointed.lock_unpoisoned().push(request.snapshot);
                Ok(ack)
            }) as makima_storage::checkpoint::CheckpointFuture
        },
    );
    let coordinator = makima_agent::session::coordinator::SessionCoordinatorHandle::register(
        makima_agent::session::coordinator::SessionCoordinatorParams {
            session_id: id,
            catalog: Default::default(),
            definitions: makima_agent::session::coordinator::builtin_option_definitions(
                &model_id(STARTUP_MODEL),
                [model_id(STARTUP_MODEL), model_id(TARGET_MODEL)],
                false,
                true,
                false,
                thinking,
            ),
            persisted_options: Default::default(),
            model_policy: Arc::new(ModelPolicy::default()),
            checkpoint: Arc::new(ClaimingWriter(checkpoint)),
            mailbox: handle.mailbox.clone(),
        },
    )
    .unwrap();
    let shared = Arc::new(Mutex::new(Shared::new()));
    let trusted_root = smol::block_on(makima_lua::orchestration::bind_frontend_root(
        &handle,
        &coordinator,
        &root_target,
        Arc::new({
            let provider = Arc::clone(&provider);
            move |id: ModelId| {
                let provider = Arc::clone(&provider);
                let model = sdk_model(id);
                Box::pin(async move { Ok(PreparedProvider { model, provider }) })
            }
        }),
    ))
    .unwrap();
    assert_eq!(
        agent.effective_config().unwrap().unwrap().settings.thinking,
        thinking
    );
    assert_eq!(
        coordinator
            .read()
            .options()
            .options
            .iter()
            .find(|option| {
                option.definition.id.as_ref() == makima_agent::session::options::THINKING_OPTION_ID
            })
            .unwrap()
            .current_value
            .as_ref(),
        thinking.to_string()
    );
    let (child_completing, child_completion_gate) = flume::bounded(1);
    let (child_completion_release, child_completion_resume) = flume::bounded(1);
    let root_id = agent.id();
    let child_storage = StateDir::from_path(state_dir.path().to_path_buf());
    let mut child_seed = StoredSession::new(model_id(STARTUP_MODEL), &cwd.to_string_lossy());
    child_seed.id = id;
    child_seed.save(&child_storage).unwrap();
    let child_checkpoint = Arc::new(SessionWriter::with_store(
        Arc::new(GateStore::new(
            child_storage.store().unwrap(),
            terminal_sync_gate(
                SDK_ROOT_RESPONSE,
                (terminal_started.clone(), terminal_resume.clone()),
            ),
        )),
        &child_seed,
    ));
    smol::block_on(child_checkpoint.bind_journal(handle.manager.journal())).unwrap();
    let catalog = ModelCatalog::new(Arc::clone(&providers), Arc::default());
    let services = Arc::new_cyclic(|weak| {
        let persistence = makima_lua::orchestration::child_persistence("SDK", weak.clone());
        let persist = persistence.1;
        makima_lua::orchestration::frontend_root(
            trusted_root.clone(),
            persistence.0,
            coordinator.clone(),
        ).with_completion(Arc::new(move |target, history| {
        let save = persist(target, history.clone());
        let is_child = target.manager().node(target.id()).unwrap().parent_id == Some(root_id);
        let entered = child_completing.clone();
        let release = child_completion_resume.clone();
        Box::pin(async move {
            if is_child {
                assert!(history.messages.iter().flat_map(|message| &message.content).any(|block| matches!(block, ContentBlock::Text { text } if text == SDK_CHILD_RESPONSE)));
                entered.send_async(()).await.map_err(|error| error.to_string())?;
                release.recv_async().await.map_err(|error| error.to_string())?;
            }
            save.await
        })
    }))
    });
    lua_handle.install_orchestration_services(services.clone());
    let commands = SdkCommands::new(
        host.command_registry(),
        &[],
        SessionCommandHost::new(
            handle.control_tx.clone(),
            coordinator.clone(),
            Arc::default(),
        )
        .with_admission_context(trusted_root),
    )
    .unwrap();
    host.wait_for_worker_barrier_for_test();
    assert!(matches!(
        smol::block_on(commands.dispatch_input("/sdk_spawn", &[])),
        InputDispatch::Dispatched(CommandOutcome::Completed)
    ));
    assert_eq!(notices.recv_timeout(HANG_GUARD).unwrap(), SDK_COMMAND_DONE);
    assert_eq!(
        handle
            .manager
            .snapshot()
            .iter()
            .filter(|node| node.graph_lifecycle == makima_agent::GraphLifecycle::Live)
            .count(),
        1
    );
    let closed_child = handle
        .manager
        .snapshot()
        .into_iter()
        .find(|node| node.parent_id == Some(agent.id()))
        .unwrap()
        .agent_id;
    let initial_checkpoint_count = {
        let saved = checkpointed.lock_unpoisoned();
        assert_eq!(saved.len(), 1);
        let initialized = &saved[0];
        assert_eq!(initialized.kind, SessionCheckpointKind::Config);
        let config = &initialized.config.as_ref().unwrap().config;
        assert_eq!(config.model.id.to_string(), STARTUP_MODEL);
        assert_eq!(config.thinking, thinking);
        let journal = initialized.journal.as_ref().unwrap();
        assert!(journal.state.iter().any(|record| {
            record.agent == Some(agent.id())
                && matches!(&record.change,
                    StateChange::Context { source, .. }
                    if source == SDK_CONTEXT_MANIFEST)
        }));
        assert!(
            journal
                .histories
                .get(&agent.id())
                .is_none_or(|history| history.messages.is_empty())
        );
        saved.len()
    };
    assert!(received.is_empty());
    let root_actor = agent.actor().unwrap();
    assert!(root_actor.latest_ticket().is_none());
    assert_eq!(root_actor.committed_message_count(), 0);
    assert!(matches!(
        smol::block_on(commands.dispatch_input("/model not-a-model", &[])),
        InputDispatch::Dispatched(CommandOutcome::Failed(_))
    ));
    assert_eq!(
        coordinator.read().model().unwrap().to_string(),
        STARTUP_MODEL
    );
    assert_eq!(
        checkpointed.lock_unpoisoned().len(),
        initial_checkpoint_count
    );

    let result = smol::block_on(commands.dispatch_input(&format!("/model {TARGET_MODEL}"), &[]));
    assert!(
        matches!(result, InputDispatch::Dispatched(CommandOutcome::Completed)),
        "{result:?}"
    );
    assert_eq!(
        coordinator.read().model().unwrap().to_string(),
        TARGET_MODEL
    );
    assert_eq!(
        coordinator.read().options().options[0]
            .current_value
            .as_ref(),
        TARGET_MODEL
    );
    assert_eq!(
        checkpointed.lock_unpoisoned().len(),
        initial_checkpoint_count + 1
    );
    assert_eq!(
        checkpointed.lock_unpoisoned()[initial_checkpoint_count]
            .config
            .as_ref()
            .unwrap()
            .config
            .model
            .id
            .to_string(),
        TARGET_MODEL
    );
    assert_eq!(
        agent
            .effective_config()
            .unwrap()
            .unwrap()
            .settings
            .model
            .id
            .to_string(),
        TARGET_MODEL
    );

    discovered.set(AuthState::Saved);
    smol::block_on(catalog.check_auth(HANG_GUARD));
    assert!(
        OrchestrationServices::available_models(&*services, &agent)
            .unwrap()
            .iter()
            .any(|model| model.id == model_id(SDK_DISCOVERED_MODEL))
    );
    assert_eq!(
        checkpointed.lock_unpoisoned().len(),
        initial_checkpoint_count + 1
    );
    host.wait_for_worker_barrier_for_test();
    let (out_tx, out_rx) = flume::unbounded();
    let observer = HeadlessObserver::new(lua_handle, handle.session_id.id());
    handle
        .events
        .set_observer(move |event| observer.observe(event));
    let pump = EventPump {
        writer: SdkWriter {
            session_id: handle.session_id.clone(),
            out_tx,
        },
        shared: Arc::clone(&shared),
        read: coordinator.read(),
        permissions: Arc::clone(&handle.permissions),
        answers: handle.answers.clone(),
        include_partial_messages: false,
        synth: StreamSynth::new(),
        result_text: String::new(),
        cost: None,
        outside_turns_cost: None,
        terminal_run_id: None,
    }
    .spawn(handle.events.subscribe());
    let input = AgentInput::new(SDK_ROOT_PROMPT.into(), Vec::new());
    assert_eq!(
        smol::block_on(admit_sdk_turn(&shared, &handle, input)),
        Ok(true)
    );
    let ticket = match &shared.lock_unpoisoned().work[..] {
        [WorkCancel::Scope(CancelScope::Turn(ticket), _)] => ticket.clone(),
        _ => panic!("one SDK turn in flight"),
    };
    let permission = loop {
        let line = out_rx.recv_timeout(HANG_GUARD).unwrap();
        let message: Value = serde_json::from_str(&line).unwrap();
        if message["type"] == "control_request" {
            break message;
        }
    };
    assert_eq!(permission["request"]["tool_name"], SDK_NESTED_TOOL);
    let request_id = permission["request_id"].as_str().unwrap();
    let ask = shared.lock_unpoisoned().pending.remove(request_id).unwrap();
    handle
        .answers
        .answer(
            ask,
            decode_permission_response(&serde_json::json!({ "behavior": "allow" })).encode(),
        )
        .unwrap();
    grandchild_gate.recv_timeout(HANG_GUARD).unwrap();
    let graph = handle.manager.snapshot();
    assert_eq!(handle.manager.limits().max_concurrent_agent_turns, 1);
    assert_eq!(graph.len(), 4);
    let retained_child = graph
        .iter()
        .find(|node| node.agent_id == closed_child)
        .unwrap();
    assert_eq!(retained_child.graph_lifecycle, GraphLifecycle::Closed);
    assert!(retained_child.actor.as_ref().is_none_or(|actor| {
        actor.lifecycle == ActorLifecycle::Closed
            && actor.status == ActorStatus::Idle
            && actor.queued == 0
    }));
    let root = graph
        .iter()
        .find(|node| node.agent_id == agent.id())
        .unwrap();
    assert_eq!(root.parent_id, None);
    let grandchild = graph.iter().find(|node| node.depth == 2).unwrap();
    let child = graph
        .iter()
        .find(|node| Some(node.agent_id) == grandchild.parent_id)
        .unwrap();
    assert_eq!(child.parent_id, Some(agent.id()));
    assert_ne!(child.agent_id, closed_child);
    assert_eq!((child.depth, grandchild.depth), (1, 2));
    assert_eq!(grandchild.root_id, agent.id());
    let child_ref = handle.manager.lookup(child.agent_id).unwrap();
    let child_key = services.history_key(&child_ref).unwrap();
    let child_config = child_ref.effective_config().unwrap().unwrap();
    assert_eq!(child_config.model.id.to_string(), STARTUP_MODEL);
    assert_eq!(child_config.thinking, makima_providers::ThinkingConfig::Off);
    assert!(!child_config.fast);
    let persisted = StoredSession::load(id, &child_storage).unwrap();
    let stored = &persisted.agents()[&child.agent_id];
    assert_eq!(stored.parent, Some(agent.id()));
    assert_eq!(usize::try_from(stored.depth).unwrap(), child.depth);
    assert_eq!(stored.transcript_key, child_key);
    assert_eq!(stored.label, child.metadata.label);
    let state = persisted.latest_state().unwrap();
    let config = state.scopes[&Some(child.agent_id)].config.as_ref().unwrap();
    assert_eq!(config.model, child_config.model.id);
    assert_eq!(config.thinking, Some(child_config.thinking.into()));
    assert_eq!(config.fast, child_config.fast);
    let child_history = &persisted.subagent_messages()[&child_key];
    let current = child_ref.manager().journal().snapshot();
    assert!(
        current.histories[&child_ref.id()]
            .messages
            .starts_with(child_history)
    );
    assert!(child_history.iter().any(|message| {
        message
            .content
            .iter()
            .any(|block| matches!(block, ContentBlock::Text { text } if text == SDK_CHILD_PROMPT))
    }));
    assert!(!child_history.iter().any(|message| {
        message
            .content
            .iter()
            .any(|block| matches!(block, ContentBlock::Text { text } if text == SDK_CHILD_RESPONSE))
    }));
    assert_eq!(
        coordinator.read().model().unwrap().to_string(),
        TARGET_MODEL
    );
    assert_eq!(
        checkpointed.lock_unpoisoned().len(),
        initial_checkpoint_count + 1
    );
    let child_ticket = child_ref.actor().unwrap().latest_ticket().unwrap();
    assert!(child_ticket.peek_result().is_none());
    grandchild_release.send(()).unwrap();
    child_completion_gate.recv_timeout(HANG_GUARD).unwrap();
    assert!(child_ticket.peek_result().is_none());
    assert!(ticket.peek_result().is_none());
    let mut requests = received.try_iter().collect::<Vec<_>>();
    assert_eq!(requests.len(), 4);
    assert!(terminal_gate.try_recv().is_err());
    let committed = commit_patch(
        services.as_ref(),
        &child_ref,
        ConfigPatch {
            model: Some(PreparedProvider {
                model: sdk_model(model_id(TARGET_MODEL)),
                provider: Arc::clone(&provider),
            }),
            ..Default::default()
        },
    );
    assert_eq!(committed.config.model.id.to_string(), TARGET_MODEL);
    let saved = StoredSession::load(id, &child_storage).unwrap();
    assert_eq!(
        saved.latest_state().unwrap().scopes[&Some(child.agent_id)]
            .config
            .as_ref()
            .unwrap()
            .model,
        model_id(TARGET_MODEL)
    );
    child_completion_release.send(()).unwrap();
    terminal_gate.recv_timeout(HANG_GUARD).unwrap();
    let persisted = StoredSession::load(id, &child_storage).unwrap();
    let state = persisted.latest_state().unwrap();
    let saved = state.scopes[&Some(child.agent_id)].config.as_ref().unwrap();
    assert_eq!(saved.model, model_id(TARGET_MODEL));
    assert_eq!(
        saved.thinking,
        Some(makima_providers::ThinkingConfig::Off.into())
    );
    assert!(!saved.fast);
    let child_history = persisted.subagent_messages().get(&child_key).unwrap();
    assert!(
        child_history
            .iter()
            .flat_map(|message| &message.content)
            .any(
                |block| matches!(block, ContentBlock::Text { text } if text == SDK_CHILD_RESPONSE)
            )
    );
    let sealed = ticket.peek_result().unwrap();
    assert!(matches!(sealed.outcome, TurnOutcome::Completed { .. }));
    assert_eq!(sealed.text, SDK_ROOT_RESPONSE);
    assert!(ticket.peek().is_none());
    let mut output = Vec::new();
    loop {
        let line = out_rx.recv_timeout(HANG_GUARD).unwrap();
        let message: Value = serde_json::from_str(&line).unwrap();
        let root_assistant = message["type"] == "assistant"
            && message["parent_tool_use_id"].is_null()
            && content_text(&message["message"]["content"]).as_deref() == Some(SDK_ROOT_RESPONSE);
        output.push(message);
        if root_assistant {
            break;
        }
    }
    output.extend(
        out_rx
            .try_iter()
            .map(|line| serde_json::from_str::<Value>(&line).unwrap()),
    );
    assert!(output.iter().all(|message| message["type"] != "result"));
    assert!(!shared.lock_unpoisoned().work.is_empty());
    assert_eq!(
        checkpointed.lock_unpoisoned().len(),
        initial_checkpoint_count + 1
    );
    terminal_release.send(()).unwrap();
    loop {
        let line = out_rx.recv_timeout(HANG_GUARD).unwrap();
        let message: Value = serde_json::from_str(&line).unwrap();
        let terminal = message["type"] == "result";
        output.push(message);
        if terminal {
            break;
        }
    }
    assert!(matches!(
        smol::block_on(ticket.wait()),
        TurnOutcome::Completed { .. }
    ));
    assert!(shared.lock_unpoisoned().work.is_empty());
    let before_version = coordinator.read().options().version;
    let selected_thinking =
        makima_providers::ThinkingConfig::Effort(makima_providers::Effort::High);
    let committed = commit_patch(
        services.as_ref(),
        &agent,
        ConfigPatch {
            thinking: Some(selected_thinking),
            ..Default::default()
        },
    );
    assert_eq!(committed.config.model.id.to_string(), TARGET_MODEL);
    assert!(!committed.config.fast);
    assert_eq!(committed.config.thinking, selected_thinking);
    assert_eq!(
        agent.effective_config().unwrap().unwrap().settings.thinking,
        selected_thinking
    );
    assert!(coordinator.read().options().version > before_version);
    assert_eq!(
        checkpointed.lock_unpoisoned().len(),
        initial_checkpoint_count + 2
    );
    catalog.attach(&services);
    late.set(AuthState::Saved);
    smol::block_on(providers.check_auth(|| {}));
    smol::block_on(catalog.apply(&model_id(SDK_LATE_MODEL).provider));
    let options = coordinator.read().options();
    let values = &options.options[0].definition.values;
    for spec in [SDK_DISCOVERED_MODEL, SDK_LATE_MODEL] {
        assert!(values.iter().any(|value| &*value.value == spec));
    }
    {
        let saved = checkpointed.lock_unpoisoned();
        assert_eq!(saved.len(), initial_checkpoint_count + 3);
        let published_options = &saved[initial_checkpoint_count + 2];
        assert_eq!(published_options.kind, SessionCheckpointKind::Options);
        assert!(published_options.history.is_none());
        assert!(published_options.config.is_none());
        assert_eq!(published_options.options, options);
    }
    smol::block_on(catalog.apply(&model_id(SDK_LATE_MODEL).provider));
    assert_eq!(
        checkpointed.lock_unpoisoned().len(),
        initial_checkpoint_count + 3
    );
    let manager = handle.manager.clone();
    let InteractiveHandle { input_tx, task, .. } = handle;
    drop(input_tx);
    smol::block_on(futures_lite::future::or(
        async {
            task.await;
            pump.await;
        },
        async {
            smol::Timer::after(HANG_GUARD).await;
            panic!("{SDK_SETTLEMENT_TIMEOUT}");
        },
    ));
    output.extend(
        out_rx
            .try_iter()
            .map(|line| serde_json::from_str::<Value>(&line).unwrap()),
    );
    let results = output
        .iter()
        .filter(|message| message["type"] == "result")
        .collect::<Vec<_>>();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0]["result"], SDK_ROOT_RESPONSE);
    assert_eq!(results[0]["is_error"], false);
    let saved = checkpointed.lock_unpoisoned();
    assert_eq!(saved.len(), initial_checkpoint_count + 3);
    drop(saved);
    smol::block_on(child_checkpoint.drain()).unwrap();
    let durable = StoredSession::load(id, &child_storage).unwrap();
    assert!(
        durable
            .messages()
            .iter()
            .flat_map(|message| &message.content)
            .any(|block| matches!(block, ContentBlock::Text { text } if text == SDK_ROOT_RESPONSE))
    );
    requests.extend(received.try_iter());
    assert_eq!(requests.len(), 5);
    assert!(requests.iter().all(|(model, options)| model == TARGET_MODEL
        && options.thinking == thinking
        && !options.fast));
    let expected_usage = requests.iter().fold(TokenUsage::default(), |mut sum, _| {
        sum += SDK_NESTED_RESPONSE_USAGE;
        sum
    });
    assert_eq!(durable.token_usage, expected_usage);
    assert_eq!(durable.usage_by_model().len(), 1);
    assert_eq!(
        durable.usage_by_model()[&sdk_model(model_id(TARGET_MODEL)).id],
        expected_usage.billed(None)
    );
    let graph = manager.snapshot();
    assert!(!graph.is_empty());
    for node in graph {
        assert!(matches!(
            node.graph_lifecycle,
            GraphLifecycle::Closed | GraphLifecycle::Dormant
        ));
        assert_eq!(node.residency, AgentResidency::Dormant);
        assert!(manager.runner_finished(node.agent_id).unwrap());
        let retained = manager.lookup(node.agent_id).unwrap();
        assert!(!retained.is_live());
        assert!(retained.validate_live().is_err());
        assert!(retained.actor().is_err());
        assert!(retained.effective_config().is_err());
        if let Some(actor) = node.actor {
            assert!(matches!(
                actor.lifecycle,
                ActorLifecycle::Closed | ActorLifecycle::Shutdown
            ));
            assert_eq!(actor.status, ActorStatus::Idle);
            assert_eq!(actor.active_turn, None);
            assert_eq!(actor.queued, 0);
        }
    }
    smol::block_on(coordinator.close()).unwrap();
}

#[test_case(PermissionMode::Default ; "default")]
#[test_case(PermissionMode::AcceptEdits ; "accept_edits")]
#[test_case(PermissionMode::Plan ; "plan")]
fn sdk_permission_mode_disables_persisted_yolo(mode: PermissionMode) {
    use std::sync::Mutex as StdMutex;

    let checkpointed = Arc::new(StdMutex::new(Vec::new()));
    let checkpointed_clone = Arc::clone(&checkpointed);
    let id = MakimaId::generate();
    let coordinator = makima_agent::session::coordinator::SessionCoordinatorHandle::register(
        makima_agent::session::coordinator::SessionCoordinatorParams {
            session_id: id,
            catalog: Default::default(),
            definitions: makima_agent::session::coordinator::builtin_option_definitions(
                &model_id(STARTUP_MODEL),
                [model_id(STARTUP_MODEL)],
                true,
                false,
                false,
                makima_agent::ThinkingConfig::Off,
            ),
            persisted_options: Default::default(),
            model_policy: Arc::new(ModelPolicy::default()),
            checkpoint: Arc::new(ClaimingWriter(Arc::new(
                move |request: makima_storage::checkpoint::CheckpointRequest<
                    makima_agent::session::coordinator::SessionCheckpoint,
                >| {
                    let checkpointed = Arc::clone(&checkpointed_clone);
                    Box::pin(async move {
                        let ack = makima_storage::checkpoint::CheckpointAck::for_request(&request);
                        checkpointed.lock_unpoisoned().push(request.snapshot);
                        Ok(ack)
                    }) as makima_storage::checkpoint::CheckpointFuture
                },
            ))),
            mailbox: makima_agent::SessionMailbox::new(id),
        },
    )
    .unwrap();
    let mut params = idle_params();
    params.session_id = Some(SessionRef::from(id));
    params.yolo = true;
    let (entered, _) = flume::unbounded();
    let (_release, release) = flume::unbounded();
    let provider: Arc<dyn Provider> = Arc::new(GatedProvider { entered, release });
    let prepared_provider = Arc::clone(&provider);
    let handle = headless::spawn_interactive_with_binding(
        params,
        Box::new(move |model| {
            Box::pin(async move {
                Ok(PreparedProvider {
                    model,
                    provider: prepared_provider,
                })
            })
        }),
        None,
        None,
    );
    let root = smol::block_on(handle.initialized_root()).unwrap();
    let permissions = Arc::clone(&handle.permissions);
    coordinator
        .bind_permissions(Arc::clone(&permissions))
        .unwrap();
    coordinator
        .bind_actor(
            root,
            Arc::new(move |id| {
                let provider = Arc::clone(&provider);
                Box::pin(async move {
                    Ok(PreparedProvider {
                        model: Model::from_id(id),
                        provider,
                    })
                })
            }),
            Arc::new(|_| {}),
        )
        .unwrap();
    assert!(permissions.is_yolo());

    let committed = StdMutex::new(Vec::new());
    let set_mode = |key: &str| {
        committed.lock_unpoisoned().push(key.to_owned());
        Ok(())
    };
    set_permission_mode(mode, &coordinator, &set_mode).unwrap();

    assert!(!permissions.is_yolo());
    let expected = if mode == PermissionMode::Plan {
        ModeId::Plan.key()
    } else {
        ModeId::Build.key()
    };
    assert_eq!(*committed.lock_unpoisoned(), [expected]);
    let snapshot = coordinator.read().options();
    let yolo = snapshot
        .options
        .iter()
        .find(|option| {
            option.definition.id.as_ref() == makima_agent::session::options::YOLO_OPTION_ID
        })
        .unwrap();
    assert_eq!(
        yolo.current_value.as_ref(),
        makima_agent::session::options::DISABLED_VALUE
    );
    let checkpointed = checkpointed.lock_unpoisoned();
    assert_eq!(checkpointed.len(), 1);
    let checkpointed_yolo = checkpointed[0]
        .options
        .options
        .iter()
        .find(|option| {
            option.definition.id.as_ref() == makima_agent::session::options::YOLO_OPTION_ID
        })
        .unwrap();
    assert_eq!(
        checkpointed_yolo.current_value.as_ref(),
        makima_agent::session::options::DISABLED_VALUE
    );
    drop(checkpointed);
    smol::block_on(handle.task.cancel());
    smol::block_on(coordinator.close()).unwrap();
}

#[test_case(Some(true), PermissionMode::Default, false, PermissionMode::BypassPermissions ; "bare_resume_restores_enabled")]
#[test_case(Some(false), PermissionMode::BypassPermissions, false, PermissionMode::Default ; "bare_resume_restores_disabled")]
#[test_case(None, PermissionMode::BypassPermissions, false, PermissionMode::BypassPermissions ; "new_session_uses_startup")]
#[test_case(Some(false), PermissionMode::Plan, false, PermissionMode::Plan ; "restored_disabled_preserves_plan")]
#[test_case(Some(true), PermissionMode::Plan, true, PermissionMode::Plan ; "explicit_plan_overrides_resumed_yolo")]
#[test_case(Some(true), PermissionMode::Default, true, PermissionMode::Default ; "explicit_default_overrides_resumed_yolo")]
#[test_case(Some(true), PermissionMode::Plan, true, PermissionMode::Plan ; "explicit_plan_overrides_forked_yolo")]
#[test_case(Some(true), PermissionMode::Default, true, PermissionMode::Default ; "explicit_default_overrides_forked_yolo")]
fn sdk_yolo_restore_precedence(
    persisted: Option<bool>,
    startup: PermissionMode,
    explicit: bool,
    expected: PermissionMode,
) {
    assert_eq!(
        restored_permission_mode(persisted, startup, explicit),
        expected
    );
}

#[test]
fn sdk_bare_model_returns_shared_usage_error() {
    let commands = sdk_commands(CommandRegistry::new());
    assert!(matches!(
        smol::block_on(commands.dispatch_input("/model", &[])),
        InputDispatch::Dispatched(CommandOutcome::Failed(CommandError::Producer(message)))
            if message.as_ref() == makima_agent::command::NONINTERACTIVE_MODEL_USAGE
    ));
}

#[test]
fn sdk_command_behavior_owns_attachment_policy() {
    let registry = CommandRegistry::new();
    let plugin = registry.create_producer(makima_commands::ProducerPrecedence::Plugin);
    let mut inspect = registration("/inspect", || CommandOutcome::Completed);
    inspect.behavior = Arc::new(ReplaceAttachment);
    let mut reject = registration("/reject", || CommandOutcome::Completed);
    reject.behavior = Arc::new(RejectAttachment);
    plugin.replace(vec![inspect, reject]).unwrap();
    let commands = sdk_commands(registry);
    let images = vec![ImageSource::new(
        makima_providers::ImageMediaType::Png,
        Arc::from("AAAA"),
    )];

    let InputDispatch::Dispatched(CommandOutcome::AgentTurn(turn)) =
        smol::block_on(commands.dispatch_input("/inspect now", &images))
    else {
        panic!("attachment-aware command did not return an agent turn");
    };
    let input = command_attachments::agent_input(turn).unwrap();
    assert_eq!(input.message, "inspected");
    assert_eq!(input.images.len(), 1);
    assert_eq!(
        input.images[0].media_type,
        makima_providers::ImageMediaType::Jpeg
    );
    assert_eq!(input.images[0].data.as_ref(), "BBBB");

    assert!(matches!(
        smol::block_on(commands.dispatch_input("/reject", &images)),
        InputDispatch::Dispatched(CommandOutcome::Failed(CommandError::Producer(message)))
            if message.as_ref() == REJECTED_ATTACHMENT
    ));
}

#[test]
fn sdk_dispatch_returns_outcomes_and_preserves_literal_input() {
    let registry = CommandRegistry::new();
    let plugin = registry.create_producer(makima_commands::ProducerPrecedence::Plugin);
    plugin
        .replace(vec![registration("/done", || CommandOutcome::Completed)])
        .unwrap();
    let commands = sdk_commands(registry.clone());

    assert!(matches!(
        smol::block_on(registry.dispatch_input(&commands.target, "/done now".into())),
        InputDispatch::Dispatched(CommandOutcome::Completed)
    ));
    let images = vec![ImageSource::new(
        makima_providers::ImageMediaType::Gif,
        Arc::from("AAAA"),
    )];
    assert!(matches!(
        smol::block_on(commands.dispatch_input("/unknown literal", &images)),
        InputDispatch::Dispatched(CommandOutcome::Failed(CommandError::UnknownCommand(
            name
        ))) if name.as_ref() == "/unknown"
    ));
    let InputDispatch::LiteralInput(content) =
        smol::block_on(commands.dispatch_input("//unknown literal", &images))
    else {
        panic!("escaped unknown command did not remain literal input");
    };
    assert_eq!(content.text.as_ref(), "/unknown literal");
    assert_eq!(content.attachments.len(), 1);
    assert_eq!(content.attachments[0].media_type.as_ref(), "image/gif");
    assert_eq!(content.attachments[0].data.as_ref(), "AAAA");
    let InputDispatch::LiteralInput(content) =
        smol::block_on(commands.dispatch_input("///unknown literal", &[]))
    else {
        panic!("triple-slash input did not remain literal");
    };
    assert_eq!(content.text.as_ref(), "//unknown literal");
    assert!(matches!(
        smol::block_on(commands.dispatch_input("ordinary literal", &[])),
        InputDispatch::LiteralInput(_)
    ));
}

#[test]
fn sdk_unsupported_builtin_is_rejected() {
    let commands = sdk_commands(CommandRegistry::new());
    assert!(matches!(
        smol::block_on(
            commands
                .registry
                .dispatch_input(&commands.target, "/help".into())
        ),
        InputDispatch::Dispatched(CommandOutcome::Failed(CommandError::UnknownCommand(
            name
        ))) if name.as_ref() == "/help"
    ));
}

#[test_case("bash", "Bash")]
#[test_case("read", "Read")]
#[test_case("edit", "Edit")]
#[test_case("write", "Write")]
#[test_case("grep", "Grep")]
#[test_case("glob", "Glob")]
#[test_case("todo_write", "TodoWrite")]
#[test_case("webfetch", "WebFetch")]
#[test_case("websearch", "WebSearch")]
#[test_case("task_spawn", "Task")]
#[test_case("multiedit", "MultiEdit")]
#[test_case("code_execution", "CodeExecution")]
#[test_case("index", "Index")]
#[test_case("memory", "Memory")]
#[test_case("question", "Question")]
#[test_case("unknown_tool", "unknown_tool" ; "unknown passes through")]
fn makima_tool_names_map_to_claude_names(makima: &str, claude: &str) {
    assert_eq!(makima_to_claude_tool_name(makima), claude);
}

const MODEL: &str = "test-model";

fn types(events: &[Value]) -> Vec<&str> {
    events.iter().map(|e| e["type"].as_str().unwrap()).collect()
}

#[test]
fn text_delta_starts_message_and_subsequent_is_delta_only() {
    let mut synth = StreamSynth::new();
    let events = synth.text_delta(MODEL, "hi");
    assert_eq!(
        types(&events),
        [
            "message_start",
            "content_block_start",
            "content_block_delta"
        ]
    );
    assert_eq!(events[0]["message"]["model"], MODEL);
    assert_eq!(events[1]["index"], 0);
    assert_eq!(events[1]["content_block"]["type"], "text");
    assert_eq!(events[2]["delta"]["text"], "hi");

    let more = synth.text_delta(MODEL, "again");
    assert_eq!(types(&more), ["content_block_delta"]);
}

#[test]
fn block_transition_closes_previous_and_increments_index() {
    let mut synth = StreamSynth::new();
    synth.text_delta(MODEL, "a");
    let events = synth.thinking_delta(MODEL, "b");
    assert_eq!(
        types(&events),
        [
            "content_block_stop",
            "content_block_start",
            "content_block_delta"
        ]
    );
    assert_eq!(events[0]["index"], 0);
    assert_eq!(events[1]["index"], 1);
    assert_eq!(events[1]["content_block"]["type"], "thinking");
}

#[test]
fn thinking_block_end_closes_thinking_block() {
    let mut synth = StreamSynth::new();
    synth.thinking_delta(MODEL, "a");

    let events = synth.thinking_block_end();
    assert_eq!(types(&events), ["content_block_stop"]);
    assert_eq!(events[0]["index"], 0);

    let events = synth.thinking_delta(MODEL, "b");
    assert_eq!(
        types(&events),
        ["content_block_start", "content_block_delta"]
    );
    assert_eq!(events[0]["index"], 1);
    assert_eq!(events[0]["content_block"]["type"], "thinking");
}

#[test]
fn tool_use_emits_complete_block() {
    let mut synth = StreamSynth::new();
    synth.text_delta(MODEL, "a");
    let events = synth.tool_use(MODEL, "tool_1", "Read", r#"{"path":"t"}"#);
    assert_eq!(
        types(&events),
        [
            "content_block_stop",
            "content_block_start",
            "content_block_delta",
            "content_block_stop"
        ]
    );
    assert_eq!(events[1]["content_block"]["type"], "tool_use");
    assert_eq!(events[1]["content_block"]["name"], "Read");
    assert_eq!(events[2]["delta"]["type"], "input_json_delta");
}

#[test]
fn multiple_tool_uses_increment_block_index() {
    let mut synth = StreamSynth::new();
    synth.text_delta(MODEL, "x");
    let t1 = synth.tool_use(MODEL, "t1", "Read", "{}");
    let t2 = synth.tool_use(MODEL, "t2", "Write", "{}");
    let idx = |events: &[Value]| {
        events
            .iter()
            .find(|e| e["type"] == "content_block_start")
            .unwrap()["index"]
            .as_i64()
    };
    assert_eq!(idx(&t1), Some(1));
    assert_eq!(idx(&t2), Some(2));
}

#[test]
fn finish_message_closes_block_and_resets() {
    let mut synth = StreamSynth::new();
    synth.text_delta(MODEL, "a");
    let usage = TokenUsage {
        output: 5,
        ..Default::default()
    };
    let events = synth.finish_message(&usage);
    assert_eq!(
        types(&events),
        ["content_block_stop", "message_delta", "message_stop"]
    );
    assert_eq!(events[1]["usage"]["output_tokens"], 5);

    assert!(synth.finish_message(&usage).is_empty());

    let next = synth.text_delta(MODEL, "new");
    assert_eq!(next[1]["index"], 0);
}

#[test]
fn finish_message_before_start_is_empty() {
    let mut synth = StreamSynth::new();
    assert!(synth.finish_message(&TokenUsage::default()).is_empty());
}

#[test]
fn tool_use_on_fresh_synth_has_no_spurious_stop() {
    let mut synth = StreamSynth::new();
    let events = synth.tool_use(MODEL, "t1", "Read", r#"{"path":"x"}"#);
    assert_eq!(events[0]["type"], "message_start");
    let start_pos = events
        .iter()
        .position(|e| e["type"] == "content_block_start")
        .unwrap();
    let stop_pos = events
        .iter()
        .position(|e| e["type"] == "content_block_stop")
        .unwrap();
    assert!(stop_pos > start_pos);
}

#[test_case(serde_json::json!({"subtype": "initialize"}), None ; "initialize_succeeds")]
#[test_case(serde_json::json!({"subtype": "interrupt"}), None ; "interrupt_succeeds")]
#[test_case(
    serde_json::json!({"subtype": "set_permission_mode", "mode": "bogus"}),
    Some(INVALID_PERMISSION_MODE_ERROR) ;
    "unknown_permission_mode_is_rejected"
)]
#[test_case(
    serde_json::json!({"subtype": "set_model", "model": 1}),
    Some(INVALID_MODEL_ERROR) ;
    "non_string_model_is_rejected"
)]
#[test_case(
    serde_json::json!({"subtype": "future"}),
    Some(UNSUPPORTED_SUBTYPE_ERROR) ;
    "unknown_subtype_is_answered_as_unsupported"
)]
fn control_request_is_answered_by_its_subtype(request: Value, expected_error: Option<&str>) {
    const REQUEST_ID: &str = "control";
    let directory = tempfile::tempdir().unwrap();
    let cwd = directory.path().to_path_buf();
    let (out_tx, out_rx) = flume::unbounded();
    let session = SdkSession::new(
        reset_sdk_params(cwd.clone()),
        StateDir::from_path(cwd),
        out_tx,
    )
    .unwrap();
    let (user_tx, _user_rx) = flume::unbounded();
    let message = serde_json::json!({
        "type": "control_request",
        "request_id": REQUEST_ID,
        "request": request,
    });
    assert!(
        handle_sdk_message(&session, &user_tx, serde_json::from_value(message).unwrap()).unwrap()
    );
    let response = from_fn(|| out_rx.recv_timeout(HANG_GUARD).ok())
        .map(|line| serde_json::from_str::<Value>(&line).unwrap())
        .find(|record| record["type"] == "control_response")
        .expect("the control request is answered");
    assert_eq!(response["response"]["request_id"], REQUEST_ID);
    match expected_error {
        Some(error) => {
            assert_eq!(response["response"]["subtype"], "error");
            assert_eq!(response["response"]["error"], error);
        }
        None => assert_eq!(response["response"]["subtype"], "success"),
    }
    smol::block_on(session.current().close()).unwrap();
}

/// A model the client switches to is remembered for the next run.
#[test]
fn a_set_model_request_is_remembered() {
    const REQUEST_ID: &str = "switch";
    const OTHER_MODEL: &str = "sdk-reset/other";
    let directory = tempfile::tempdir().unwrap();
    let cwd = directory.path().to_path_buf();
    let storage = StateDir::from_path(cwd.clone());
    let (out_tx, out_rx) = flume::unbounded();
    let mut params = reset_sdk_params(cwd);
    let models =
        [RESET_MODEL, OTHER_MODEL].map(|spec| ModelInfo::id_only(model_id(spec).id.to_string()));
    params.providers = makima_lua::test_support::offline_registry(
        RESET_PROVIDER,
        Arc::new(Mutex::new(models.to_vec())),
    );
    let session = SdkSession::new(params, storage.clone(), out_tx).unwrap();
    let (user_tx, _user_rx) = flume::unbounded();
    let message = serde_json::json!({
        "type": "control_request",
        "request_id": REQUEST_ID,
        "request": { "subtype": "set_model", "model": OTHER_MODEL },
    });

    assert!(
        handle_sdk_message(&session, &user_tx, serde_json::from_value(message).unwrap()).unwrap()
    );

    let response = from_fn(|| out_rx.recv_timeout(HANG_GUARD).ok())
        .map(|line| serde_json::from_str::<Value>(&line).unwrap())
        .find(|record| record["type"] == "control_response")
        .expect("the control request is answered");
    assert_eq!(response["response"]["subtype"], "success");
    drop(user_tx);
    end_session(session, async { Ok(()) }, &StopRequest::default()).unwrap();
    assert_eq!(
        makima_storage::model::stored_recents(&storage)
            .unwrap()
            .first(),
        Some(&model_id(OTHER_MODEL))
    );
}

#[test]
fn permission_mode_resolve() {
    assert_eq!(
        PermissionMode::resolve(None, false),
        PermissionMode::Default
    );
    assert_eq!(
        PermissionMode::resolve(None, true),
        PermissionMode::BypassPermissions
    );
    assert_eq!(
        PermissionMode::resolve(Some("plan"), true),
        PermissionMode::Plan
    );
    assert_eq!(
        PermissionMode::resolve(Some("bogus"), false),
        PermissionMode::Default
    );
}

#[test]
fn content_text_extracts_from_all_shapes() {
    assert_eq!(content_text(&serde_json::json!("hi")), Some("hi".into()));
    let blocks = serde_json::json!([
        {"type": "text", "text": "a"},
        {"type": "image", "source": {}},
        {"type": "text", "text": "b"},
    ]);
    assert_eq!(content_text(&blocks), Some("a\nb".into()));
    assert_eq!(content_text(&serde_json::json!(42)), None);
}

#[test]
fn content_images_extracts_base64_blocks() {
    let blocks = serde_json::json!([
        {"type": "text", "text": "look at this"},
        {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": "AAAA"}},
        {"type": "image", "source": {"type": "base64", "media_type": "image/jpeg", "data": "BBBB"}},
    ]);
    let images = content_images(&blocks);
    assert_eq!(images.len(), 2);
    assert_eq!(&*images[0].data, "AAAA");
    assert_eq!(&*images[1].data, "BBBB");

    // Non-array content and malformed image blocks yield no images.
    assert!(content_images(&serde_json::json!("hi")).is_empty());
    let bad = serde_json::json!([{"type": "image", "source": {"data": "x"}}]);
    assert!(content_images(&bad).is_empty());
}

fn subagent_info() -> SubagentInfo {
    SubagentInfo {
        agent_id: AgentId::generate(),
        parent_agent_id: None,
        parent_tool_use_id: SDK_PARENT_TOOL_USE.into(),
        name: "research".into(),
        prompt: None,
        model: None,
        opts: None,
    }
}

/// A subagent runs a whole response while the root agent's is open: the
/// partial messages show one unbroken root response, and the subagent's
/// complete message and permission request still go out, and so does the news
/// that the request needs no answer anymore.
#[test]
fn partial_messages_stream_only_the_root_agent() {
    const TOOL_USE: &str = "child_tool";
    let (out_tx, out_rx) = flume::unbounded();
    let answers = AnswerRouter::default();
    let ask = answers.register(AgentId::generate());
    let mut pump = EventPump {
        writer: SdkWriter {
            session_id: SessionRef::generate(),
            out_tx,
        },
        shared: Arc::new(Mutex::new(Shared::new())),
        read: unbound_coordinator(MakimaId::generate()).read(),
        permissions: Arc::new(test_permissions()),
        answers,
        include_partial_messages: true,
        synth: StreamSynth::new(),
        result_text: String::new(),
        cost: None,
        outside_turns_cost: None,
        terminal_run_id: None,
    };
    let mut handle = |subagent: Option<&SubagentInfo>, event| {
        pump.handle(Envelope {
            event,
            subagent: subagent.cloned(),
            identity: None,
        })
        .unwrap();
    };
    let thinking = |text: &str| AgentEvent::ThinkingDelta { text: text.into() };
    let turn_complete = || {
        AgentEvent::TurnComplete(Box::new(TurnCompleteEvent {
            message: Message::default(),
            usage: TokenUsage::default(),
            model: model_id(STARTUP_MODEL),
            cost: None,
            context_size: None,
            context_window: 0,
        }))
    };
    let tool_input = serde_json::json!({ "command": "true" });
    let subagent = subagent_info();

    handle(None, thinking(SDK_ROOT_RESPONSE));
    for event in [
        thinking(SDK_CHILD_RESPONSE),
        AgentEvent::ThinkingBlockEnd,
        AgentEvent::TextDelta {
            text: SDK_CHILD_RESPONSE.into(),
        },
        AgentEvent::ToolStart(Box::new(ToolStartEvent {
            call: TOOL_USE.into(),
            tool: SDK_NESTED_TOOL.into(),
            summary: String::new(),
            render_header: None,
            annotation: None,
            input: None,
            raw_input: Some(tool_input.clone()),
            output: None,
            children: None,
        })),
        AgentEvent::PermissionRequest {
            call: TOOL_USE.into(),
            ask: ask.key(),
            tool: ToolKey::native(SDK_NESTED_TOOL),
            scopes: Vec::new(),
            called: SDK_NESTED_TOOL.into(),
            input: Arc::new(tool_input.clone()),
        },
        AgentEvent::PermissionWithdrawn {
            call: TOOL_USE.into(),
            ask: ask.key(),
        },
        turn_complete(),
    ] {
        handle(Some(&subagent), event);
    }
    handle(None, thinking(SDK_ROOT_RESPONSE));
    handle(None, turn_complete());

    let (partial, complete): (Vec<Value>, Vec<Value>) = out_rx
        .try_iter()
        .map(|line| serde_json::from_str::<Value>(&line).unwrap())
        .partition(|record| record["type"] == "stream_event");
    let partial: Vec<_> = partial
        .iter()
        .map(|record| record["event"].clone())
        .collect();
    assert_eq!(
        types(&partial),
        [
            "message_start",
            "content_block_start",
            "content_block_delta",
            "content_block_delta",
            "content_block_stop",
            "message_delta",
            "message_stop"
        ]
    );
    assert_eq!(partial[2]["delta"]["thinking"], SDK_ROOT_RESPONSE);
    assert_eq!(partial[3]["delta"]["thinking"], SDK_ROOT_RESPONSE);
    assert_eq!(
        types(&complete),
        [
            "tool_call",
            "control_request",
            "control_cancel_request",
            "assistant",
            "assistant"
        ]
    );
    assert_eq!(complete[1]["request"]["input"], tool_input);
    assert_eq!(complete[2]["request_id"], complete[1]["request_id"]);
    assert_eq!(complete[3]["parent_tool_use_id"], SDK_PARENT_TOOL_USE);
    assert!(complete[4]["parent_tool_use_id"].is_null());
}

#[test]
fn subagent_outcome_does_not_retire_sdk_turn() {
    let (out_tx, out_rx) = flume::unbounded();
    let shared = Arc::new(Mutex::new(Shared::new()));
    let (trigger, cancel) = CancelToken::new();
    begin_sdk_operation(&shared, LocalOperation::Compaction, trigger).unwrap();
    let mut pump = EventPump {
        writer: SdkWriter {
            session_id: SessionRef::generate(),
            out_tx,
        },
        shared: Arc::clone(&shared),
        read: unbound_coordinator(MakimaId::generate()).read(),
        permissions: Arc::new(test_permissions()),
        answers: AnswerRouter::default(),
        include_partial_messages: false,
        synth: StreamSynth::new(),
        result_text: String::new(),
        cost: None,
        outside_turns_cost: None,
        terminal_run_id: None,
    };
    let outcome = || {
        TurnOutcome::completed(
            makima_agent::AgentId::generate(),
            makima_agent::TurnId::generate(),
            TokenUsage::default(),
            1,
            makima_agent::DoneReason::EndTurn,
        )
    };
    pump.handle(Envelope {
        event: AgentEvent::TurnOutcome(outcome()),
        subagent: Some(subagent_info()),
        identity: None,
    })
    .unwrap();

    assert!(!cancel.is_cancelled());
    assert!(shared.lock_unpoisoned().local.is_some());
    assert!(out_rx.is_empty());
    assert_eq!(pump.terminal_run_id, None);

    pump.handle(Envelope {
        event: AgentEvent::TurnOutcome(outcome()),
        subagent: None,
        identity: None,
    })
    .unwrap();
    assert_eq!(
        out_rx
            .try_iter()
            .filter(|line| serde_json::from_str::<Value>(line).unwrap()["type"] == "result")
            .count(),
        1
    );
}

#[test_case(true ; "persistence_error_after_outcome_emits_one_result_and_warning")]
#[test_case(false ; "persistence_error_instead_of_outcome_emits_one_error_result")]
fn persistence_error_emits_exactly_one_result(outcome_first: bool) {
    let (out_tx, out_rx) = flume::unbounded();
    let mut pump = EventPump {
        writer: SdkWriter {
            session_id: SessionRef::generate(),
            out_tx,
        },
        shared: Arc::new(Mutex::new(Shared::new())),
        read: unbound_coordinator(MakimaId::generate()).read(),
        permissions: Arc::new(test_permissions()),
        answers: AnswerRouter::default(),
        include_partial_messages: false,
        synth: StreamSynth::new(),
        result_text: String::new(),
        cost: None,
        outside_turns_cost: None,
        terminal_run_id: None,
    };
    let agent_id = makima_agent::AgentId::generate();
    let turn_id = makima_agent::TurnId::generate();
    let identity = Some(makima_agent::ActorWorkIdentity::new(
        agent_id,
        makima_agent::ActorWorkKind::Turn {
            operation_id: 0,
            turn_id,
        },
        1,
    ));
    if outcome_first {
        pump.handle(Envelope {
            event: AgentEvent::TurnOutcome(TurnOutcome::completed(
                agent_id,
                turn_id,
                TokenUsage::default(),
                1,
                makima_agent::DoneReason::EndTurn,
            )),
            subagent: None,
            identity,
        })
        .unwrap();
    }
    pump.handle(Envelope {
        event: AgentEvent::ControlError {
            message: CHECKPOINT_FAILED.into(),
        },
        subagent: None,
        identity,
    })
    .unwrap();

    let records: Vec<Value> = out_rx
        .try_iter()
        .map(|line| serde_json::from_str(&line).unwrap())
        .collect();
    assert_eq!(
        records
            .iter()
            .filter(|record| record["type"] == "result")
            .count(),
        1
    );
    let warned = records.iter().any(|record| {
        record["type"] == "system"
            && record["subtype"] == "warning"
            && record["message"] == CHECKPOINT_FAILED
    });
    let failed = records.iter().any(|record| {
        record["type"] == "result"
            && record["is_error"] == true
            && record["result"] == CHECKPOINT_FAILED
    });
    assert_eq!((warned, failed), (outcome_first, !outcome_first));
}

/// A command that only waits for a compaction reports its spend in its
/// own result, and none of it reaches the next prompt's result.
#[test_case(DispatchResult::Completed ; "completed_command")]
#[test_case(DispatchResult::Command { is_error: true, text: String::new() } ; "failed_command")]
fn command_result_takes_the_spend_settled_during_it(end: DispatchResult) {
    let (out_tx, out_rx) = flume::unbounded();
    let mut pump = EventPump {
        writer: SdkWriter {
            session_id: SessionRef::generate(),
            out_tx,
        },
        shared: Arc::new(Mutex::new(Shared::new())),
        read: unbound_coordinator(MakimaId::generate()).read(),
        permissions: Arc::new(test_permissions()),
        answers: AnswerRouter::default(),
        include_partial_messages: false,
        synth: StreamSynth::new(),
        result_text: String::new(),
        cost: None,
        outside_turns_cost: None,
        terminal_run_id: None,
    };
    let root = |event| Envelope {
        event,
        subagent: None,
        identity: None,
    };
    pump.handle(root(AgentEvent::CompactionDone {
        status: makima_agent::CompactionStatus::Completed,
        context_size: Some(1),
        summary: None,
        error: None,
        cost: Some(COMPACTION_COST),
        reported: false,
    }))
    .unwrap();
    let (reported, _) = flume::bounded(1);
    pump.settle_dispatch(DispatchEnd {
        result: end,
        reported,
    })
    .unwrap();
    pump.handle(root(AgentEvent::TurnComplete(Box::new(
        makima_agent::TurnCompleteEvent {
            message: Message::default(),
            usage: TokenUsage::default(),
            model: model_id(STARTUP_MODEL),
            cost: Some(TURN_COST),
            context_size: None,
            context_window: 0,
        },
    ))))
    .unwrap();
    pump.handle(root(AgentEvent::TurnOutcome(TurnOutcome::completed(
        makima_agent::AgentId::generate(),
        makima_agent::TurnId::generate(),
        TokenUsage::default(),
        1,
        makima_agent::DoneReason::EndTurn,
    ))))
    .unwrap();
    let costs: Vec<_> = out_rx
        .try_iter()
        .map(|line| serde_json::from_str::<Value>(&line).unwrap())
        .filter(|record| record["type"] == "result")
        .map(|record| record["total_cost_usd"].as_f64().unwrap())
        .collect();
    assert_eq!(costs, [COMPACTION_COST, TURN_COST]);
}

/// A prompt's response is charged while it waits at a tool approval; an
/// unknown command answered meanwhile takes none of it, and the prompt's
/// result reports its full cost.
#[test]
fn command_result_leaves_a_running_prompts_spend() {
    const UNKNOWN_COMMAND: &str = "unknown command: /nope";
    let (out_tx, out_rx) = flume::unbounded();
    let mut pump = EventPump {
        writer: SdkWriter {
            session_id: SessionRef::generate(),
            out_tx,
        },
        shared: Arc::new(Mutex::new(Shared::new())),
        read: unbound_coordinator(MakimaId::generate()).read(),
        permissions: Arc::new(test_permissions()),
        answers: AnswerRouter::default(),
        include_partial_messages: false,
        synth: StreamSynth::new(),
        result_text: String::new(),
        cost: None,
        outside_turns_cost: None,
        terminal_run_id: None,
    };
    let agent_id = makima_agent::AgentId::generate();
    let turn_id = makima_agent::TurnId::generate();
    pump.handle(Envelope {
        event: AgentEvent::TurnComplete(Box::new(makima_agent::TurnCompleteEvent {
            message: Message::default(),
            usage: TokenUsage::default(),
            model: model_id(STARTUP_MODEL),
            cost: Some(TURN_COST),
            context_size: None,
            context_window: 0,
        })),
        subagent: None,
        identity: Some(makima_agent::ActorWorkIdentity::new(
            agent_id,
            makima_agent::ActorWorkKind::Turn {
                operation_id: 1,
                turn_id,
            },
            1,
        )),
    })
    .unwrap();
    let (reported, _) = flume::bounded(1);
    pump.settle_dispatch(DispatchEnd {
        result: DispatchResult::Command {
            is_error: true,
            text: UNKNOWN_COMMAND.into(),
        },
        reported,
    })
    .unwrap();
    pump.handle(Envelope {
        event: AgentEvent::TurnOutcome(TurnOutcome::completed(
            agent_id,
            turn_id,
            TokenUsage::default(),
            1,
            makima_agent::DoneReason::EndTurn,
        )),
        subagent: None,
        identity: None,
    })
    .unwrap();
    let costs: Vec<_> = out_rx
        .try_iter()
        .map(|line| serde_json::from_str::<Value>(&line).unwrap())
        .filter(|record| record["type"] == "result")
        .map(|record| {
            (
                record["result"].clone(),
                record["total_cost_usd"].as_f64().unwrap(),
            )
        })
        .collect();
    assert_eq!(costs[0], (Value::from(UNKNOWN_COMMAND), 0.0));
    assert_eq!(costs[1].1, TURN_COST);
}

/// The result's total counts an automatic compaction's own spend, which
/// reaches the frontend on `CompactionDone`, once, next to the turns'
/// responses. One a `/compact` result reports belongs to that result, so
/// the next turn's result leaves it out.
#[test_case(false, TURN_COST + COMPACTION_COST ; "automatic_counts")]
#[test_case(true, TURN_COST ; "reported_is_left_to_its_command")]
fn result_cost_includes_compaction_spend(reported: bool, expected: f64) {
    let (out_tx, out_rx) = flume::unbounded();
    let mut pump = EventPump {
        writer: SdkWriter {
            session_id: SessionRef::generate(),
            out_tx,
        },
        shared: Arc::new(Mutex::new(Shared::new())),
        read: unbound_coordinator(MakimaId::generate()).read(),
        permissions: Arc::new(test_permissions()),
        answers: AnswerRouter::default(),
        include_partial_messages: false,
        synth: StreamSynth::new(),
        result_text: String::new(),
        cost: None,
        outside_turns_cost: None,
        terminal_run_id: None,
    };
    let root = |event| Envelope {
        event,
        subagent: None,
        identity: None,
    };
    pump.handle(root(AgentEvent::CompactionDone {
        status: makima_agent::CompactionStatus::Completed,
        context_size: Some(1),
        summary: None,
        error: None,
        cost: Some(COMPACTION_COST),
        reported,
    }))
    .unwrap();
    pump.handle(root(AgentEvent::TurnComplete(Box::new(
        makima_agent::TurnCompleteEvent {
            message: Message::default(),
            usage: TokenUsage::default(),
            model: model_id(STARTUP_MODEL),
            cost: Some(TURN_COST),
            context_size: None,
            context_window: 0,
        },
    ))))
    .unwrap();
    pump.handle(root(AgentEvent::TurnOutcome(TurnOutcome::completed(
        makima_agent::AgentId::generate(),
        makima_agent::TurnId::generate(),
        TokenUsage::default(),
        1,
        makima_agent::DoneReason::EndTurn,
    ))))
    .unwrap();
    let result = out_rx
        .try_iter()
        .map(|line| serde_json::from_str::<Value>(&line).unwrap())
        .find(|record| record["type"] == "result")
        .unwrap();
    assert_eq!(result["total_cost_usd"], expected);
}

#[test_case("claude-opus-4-6", Some("anthropic/claude-opus-4-6"); "bare_id_of_a_known_model")]
#[test_case("claude-future", None; "bare_id_not_in_registry")]
#[test_case("openai/gpt-4", Some("openai/gpt-4"); "explicit_provider")]
fn resolve_wire_model_cases(input: &str, expected: Option<&str>) {
    let known = [model_id(TARGET_MODEL), model_id(RESTORED_MODEL)];
    assert_eq!(resolve_wire_model(input, &known), expected.map(model_id));
}

#[test]
fn decode_permission_response_variants() {
    assert!(matches!(
        decode_permission_response(&serde_json::json!({"behavior": "allow"})),
        PermissionAnswer::AllowOnce
    ));
    assert!(matches!(
        decode_permission_response(
            &serde_json::json!({"behavior": "allow", "updatedPermissions": []})
        ),
        PermissionAnswer::AllowSession
    ));
    assert!(matches!(
        decode_permission_response(&serde_json::json!({})),
        PermissionAnswer::Deny
    ));
    assert!(matches!(
        decode_permission_response(&serde_json::json!({"behavior": "something_else"})),
        PermissionAnswer::Deny
    ));
    match decode_permission_response(&serde_json::json!({"behavior": "deny", "message": "not now"}))
    {
        PermissionAnswer::DenyWithGuidance(msg) => assert_eq!(msg, "not now"),
        other => panic!("expected guidance, got {other:?}"),
    }
}

#[test]
fn bare_model_id_waits_for_a_pending_check() {
    let target = model_id(TARGET_MODEL);
    let auth = FakeAuth::new(AuthState::Configured);
    let providers = Arc::new(unchecked_registry(
        vec![(
            &*target.provider,
            auth.clone(),
            vec![ModelInfo::id_only(target.id.to_string())],
        )],
        ModelTiers::default(),
    ));
    let catalog = ModelCatalog::new(Arc::clone(&providers), Arc::default());
    let bare = Value::from(&*target.id);
    let unknown = Value::from("unknown-model");
    smol::block_on(async {
        auth.hold();
        drop(providers.check_auth(|| {}));
        let mut request = Box::pin(requested_model(Some(&bare), None, &catalog));
        assert!(
            futures_lite::future::poll_once(&mut request)
                .await
                .is_none()
        );
        auth.release();
        assert_eq!(request.await, Some(target));

        let mut settled = Box::pin(requested_model(Some(&unknown), None, &catalog));
        let answer = futures_lite::future::poll_once(&mut settled).await;
        assert_eq!(
            answer,
            Some(None),
            "nothing is pending, so nothing is awaited"
        );
    });
}

/// Both providers have the id, and the one in use is only listed once its
/// check lands. Nothing waits for that, and the other one never wins.
#[test_case(None ; "check_running")]
#[test_case(Some(AuthState::Failed) ; "check_failed")]
#[test_case(Some(AuthState::Configured) ; "checked")]
fn bare_model_id_stays_on_the_provider_in_use(checked: Option<AuthState>) {
    let current = model_id("in-use/unlisted");
    let auth = FakeAuth::new(checked.unwrap_or(AuthState::Configured));
    if checked.is_none() {
        auth.hold();
    }
    let models = || vec![ModelInfo::id_only("shared".into())];
    let configured = FakeAuth::new(AuthState::Configured);
    let providers = unchecked_registry(
        vec![
            ("other", configured, models()),
            (&*current.provider, auth, models()),
        ],
        ModelTiers::default(),
    );
    let check = providers.check_auth(|| {});
    if checked.is_some() {
        smol::block_on(check);
    }
    let catalog = ModelCatalog::new(Arc::new(providers), Arc::default());
    let requested = |id: &str| {
        let id = Value::from(id);
        let mut request = Box::pin(requested_model(Some(&id), Some(current.clone()), &catalog));
        smol::block_on(futures_lite::future::poll_once(&mut request))
    };
    assert_eq!(requested("shared"), Some(Some(model_id("in-use/shared"))));
    assert_eq!(requested("unlisted"), Some(Some(current.clone())));
}

#[test]
fn resolve_set_model_null_keeps_current_model() {
    let current = model_id(TARGET_MODEL);
    let result = resolve_set_model(Some(&Value::Null), Some(current.clone()), &[]);
    assert_eq!(result, Some(current));
}

#[test]
fn map_tool_names_in_content_maps_known_and_preserves_rest() {
    let content = serde_json::json!([
        {"type": "text", "text": "hello"},
        {"type": "tool_use", "name": "read", "id": "1", "input": {}},
        {"type": "tool_use", "name": "unknown_native", "id": "2", "input": {}},
    ]);
    let mapped = map_tool_names_in_content(&content);
    assert_eq!(mapped[0]["type"], "text");
    assert_eq!(mapped[1]["name"], "Read");
    assert_eq!(mapped[2]["name"], "unknown_native");
}
