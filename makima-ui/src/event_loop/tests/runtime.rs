use super::*;
use crate::BUNDLE;
use crate::components::keybindings::key;
use crate::model_id;
use makima_agent::memory::LONG_SESSION_BYTES;
use makima_agent::{EventSender, SubmitWhen};
use makima_lua::test_support::PluginHostTestExt;
use makima_providers::PreparedProvider;
use std::sync::atomic::AtomicBool;
use test_case::test_case;

const RECOVERY_ACTIVATION_FAILED: &str = "recovery activation failed";

fn reopen_app(
    harness: RuntimeHarness,
    session_id: MakimaId,
    test: impl FnOnce(&mut EventLoop<'_>),
) {
    run_event_loop(
        harness,
        |harness| {
            let session = AppSession::load(session_id, &harness.ctx().storage).unwrap();
            harness.runtime(session)
        },
        test,
    );
}

#[derive(Clone, Copy, PartialEq)]
enum Restore {
    NotStarted,
    LuaStillDraws,
    ResultsWait,
    Ended,
}

/// The first frame comes long before the end of a restore, and memory given
/// back before the end would only fill up again.
#[test_case(Restore::NotStarted; "not_started")]
#[test_case(Restore::LuaStillDraws; "lua_still_draws")]
#[test_case(Restore::ResultsWait; "results_wait")]
#[test_case(Restore::Ended; "ended")]
fn load_memory_is_released_once_when_the_restore_ended(restore: Restore) {
    const MESSAGES: usize = 8;
    with_event_loop_runtime(
        |harness| {
            let mut session = harness.session();
            for _ in 0..MESSAGES {
                session.push_message(Message::user("x".repeat(LONG_SESSION_BYTES / MESSAGES)));
            }
            session.save(&harness.ctx().storage).unwrap();
            harness.ctx().spawn_runtime(session, None).unwrap()
        },
        |event_loop| {
            if restore != Restore::NotStarted {
                let runtime = &mut event_loop.sessions[0];
                runtime.activate_deferred();
                // In place of the flag that Lua clears at a time of its own.
                let restoring = Arc::new(AtomicBool::new(true));
                runtime.app.restoring = Arc::clone(&restoring);
                pump_until(event_loop, |event_loop| {
                    event_loop.sessions[0].handles.events.is_empty()
                });
                restoring.store(restore == Restore::LuaStillDraws, Ordering::Relaxed);
            }
            let handles = &event_loop.sessions[0].handles;
            if restore == Restore::ResultsWait {
                EventSender::new(handles.agent_tx.clone())
                    .send(AgentEvent::QueueSettled)
                    .unwrap();
            }
            let _ = event_loop.tick();
            let left_to_release = event_loop.sessions[0].handles.release_load_memory();
            assert_eq!(left_to_release, restore != Restore::Ended);
            assert!(!event_loop.sessions[0].handles.release_load_memory());
        },
    );
}

#[test]
fn planning_switch_suspends_implementation_without_terminal_results() {
    with_event_loop(|event_loop| {
        const DRAFT: &str = "planning stays ready";
        let implementation_id = event_loop.sessions[0].id();
        let (manager, root) = event_loop.sessions[0].handles.manager_and_root();
        let actor = manager.actor(root).unwrap();
        let idle = actor.prepare_idle().unwrap();
        actor
            .submit(
                AgentInput::new("queued implementation work".into(), vec![]),
                None,
                String::new(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        let before = manager.journal().snapshot().fold().unwrap();
        assert!(!before.scopes[&Some(root)].admitted.is_empty());
        let mut parent = test_runtime(model_named("planning-model"));
        parent.app.input_box.set_input(DRAFT.into());
        parent.app.main_chat().push_user_message(DRAFT);
        let parent_id = parent.id();
        event_loop.push_runtime(parent);
        event_loop.back_to_planning(0, parent_id);
        assert!(event_loop.position(implementation_id).is_none());
        assert_eq!(event_loop.sessions[event_loop.focused].id(), parent_id);
        assert_eq!(
            event_loop.sessions[event_loop.focused]
                .app
                .input_box
                .buffer
                .value(),
            DRAFT
        );
        assert_eq!(
            event_loop.sessions[event_loop.focused].app.chats[0].last_message_text(),
            DRAFT
        );
        smol::block_on(async {
            let actor_done = async {
                while !manager.runner_finished(root).unwrap_or(true) {
                    smol::future::yield_now().await;
                }
            };
            futures_lite::future::or(actor_done, async {
                smol::Timer::after(RUNTIME_SHUTDOWN_TIMEOUT).await;
                panic!("planning switch did not suspend implementation");
            })
            .await;
        });
        let after = manager.journal().snapshot().fold().unwrap();
        assert_eq!(
            after.scopes[&Some(root)].admitted,
            before.scopes[&Some(root)].admitted
        );
        assert_eq!(
            after.scopes[&Some(root)].results,
            before.scopes[&Some(root)].results
        );
        drop(idle);
    });
}

#[test]
fn reopen_app_restores_history_after_disk_restart() {
    const HISTORY: &str = "history flushed before reopening";
    const DRAFT: &str = "draft restored into the new app";

    let harness = RuntimeHarness::new();
    let mut session = harness.session();
    let id = session.id;
    assert!(AppSession::load(id, &harness.ctx().storage).is_err());
    session.push_message(Message::user(HISTORY.into()));
    let mut runtime = harness.runtime(session);
    let runtime_generation = runtime.generation;
    let manager_generation = runtime.handles.manager_and_root().0.generation();
    let root_id = runtime.handles.manager_and_root().1;
    assert_eq!(runtime.app.state.projection.root_agent_id(), Some(root_id));
    runtime.app.input_box.set_input(DRAFT.into());

    let restarted = harness.restart(runtime);
    reopen_app(restarted, id, |event_loop| {
        let runtime = &event_loop.sessions[0];
        assert_eq!(runtime.id(), id);
        assert_ne!(runtime.generation, runtime_generation);
        assert_ne!(
            runtime.handles.manager_and_root().0.generation(),
            manager_generation
        );
        assert_eq!(
            runtime
                .app
                .state
                .projection
                .root_history()
                .unwrap()
                .messages
                .len(),
            1
        );
        assert_eq!(
            runtime
                .app
                .state
                .projection
                .root_history()
                .unwrap()
                .messages[0]
                .user_text(),
            Some(HISTORY)
        );
        let history = runtime.handles.history.load();
        assert_eq!(history.messages.len(), 1);
        assert_eq!(history.messages[0].user_text(), Some(HISTORY));
        assert_eq!(runtime.handles.manager_and_root().1, root_id);
        assert_eq!(runtime.app.state.projection.root_agent_id(), Some(root_id));
        assert_eq!(runtime.app.input_box.buffer.value(), DRAFT);
    });
}

#[test]
fn journal_spawn_preserves_child_tab_label_after_save_and_reload() {
    const CHILD_LABEL: &str = "journal child";
    const CHILD_KEY: &str = "journal-child-transcript";

    with_event_loop(|event_loop| {
        let runtime = &event_loop.sessions[0];
        let (manager, root_id) = runtime.handles.manager_and_root();
        let root = manager.lookup(root_id).unwrap();
        let config = (*root.actor().unwrap().effective_config().unwrap()).clone();
        let child = smol::block_on(manager.spawn_child_trusted_with_config(
            &root,
            config,
            AgentMetadata {
                label: Some(CHILD_LABEL.into()),
                transcript_key: Some(CHILD_KEY.into()),
                ..Default::default()
            },
            Vec::new(),
            None,
            |_| Ok::<Box<dyn ActorBackend>, String>(Box::new(ForwardedCommandBackend)),
        ))
        .unwrap();
        let child_id = child.id();
        event_loop.sync_orchestration();
        assert!(
            !event_loop.sessions[0]
                .app
                .agent_chat_index
                .contains_key(&child_id)
        );
        select_child_chat(event_loop, child_id, CHILD_LABEL);
        let runtime = event_loop.sessions.pop().unwrap();
        assert_eq!(runtime.app.chats[runtime.app.active_chat].name, CHILD_LABEL);

        let id = runtime.id();
        let journal = manager.journal();
        smol::block_on(journal.flush()).unwrap();
        let session = journal.snapshot().fold().unwrap();
        let journal_child = journal.agent(child_id).unwrap();
        assert_eq!(
            session
                .agents
                .values()
                .filter(|record| record.parent.is_some())
                .collect::<Vec<_>>(),
            [&journal_child]
        );
        release_runtime(runtime);
        let storage = &event_loop.ctx.storage;
        let loaded = AppSession::load(id, storage).unwrap();
        assert_eq!(
            loaded.agents()[&child_id].label.as_deref(),
            Some(CHILD_LABEL)
        );

        let mut runtime = event_loop.ctx.spawn_active_runtime(loaded).unwrap();
        runtime.activate_deferred();
        let app = &runtime.app;
        assert_eq!(app.chats.len(), 2);
        let tab = &app.chats[app.agent_chat_index[&child_id]];
        assert_eq!(tab.name, CHILD_LABEL);
        assert_eq!(tab.subagent_id.as_deref(), Some(CHILD_KEY));
        event_loop.sessions.push(runtime);
    });
}

#[test]
fn snapshot_crash_reopens_only_durable_history_and_files() {
    const PERSISTED: &str = "published history";
    const UNSAVED: &str = "unpublished history";
    const UNSAVED_DRAFT: &str = "draft never checkpointed";
    const ARTIFACT: &str = "artifact copied before teardown";

    let harness = RuntimeHarness::new();
    let mut session = harness.session();
    let id = session.id;
    session.push_message(Message::user(PERSISTED.into()));
    let mut runtime = harness.runtime(session);
    harness.persist_runtime(&mut runtime);
    let durable = AppSession::load(id, &harness.ctx().storage).unwrap();
    assert_eq!(durable.messages().len(), 1);
    assert_eq!(durable.messages()[0].user_text(), Some(PERSISTED));
    let manager_generation = runtime.handles.manager_and_root().0.generation();
    let runtime_generation = runtime.generation;
    let source_root = harness.ctx().storage.path().to_path_buf();
    let store = runtime.handles.offload.as_ref().unwrap();
    let artifact = store.put(ARTIFACT).unwrap();
    let artifact_path = store.path_of(&artifact);
    let artifact_relative = artifact_path
        .strip_prefix(&source_root)
        .unwrap()
        .to_path_buf();

    let mut display_history = runtime.handles.history.load().messages.as_ref().clone();
    display_history.push(Message::user(UNSAVED.into()));
    runtime
        .handles
        .history
        .store(Arc::new(HistorySnapshot::new(display_history)));
    runtime.app.input_box.set_input(UNSAVED_DRAFT.into());
    assert_eq!(runtime.handles.history.load().messages.len(), 2);
    assert_eq!(
        runtime
            .app
            .state
            .projection
            .root_history()
            .unwrap()
            .messages
            .len(),
        1
    );

    let mut restarted = harness.snapshot_crash(runtime);
    assert_ne!(restarted._temp_dir.path(), source_root);
    assert!(!source_root.exists());
    assert_eq!(
        fs::read_to_string(restarted._temp_dir.path().join(artifact_relative)).unwrap(),
        ARTIFACT
    );
    let durable = AppSession::load(id, &restarted.ctx().storage).unwrap();
    assert_eq!(durable.messages().len(), 1);
    assert_eq!(durable.messages()[0].user_text(), Some(PERSISTED));
    assert!(durable.meta.input_draft.is_none());
    restarted.ctx.as_mut().unwrap().workspace_cwd = durable.cwd.clone();
    reopen_app(restarted, id, |event_loop| {
        let runtime = &event_loop.sessions[0];
        assert_eq!(runtime.id(), id);
        assert_ne!(runtime.generation, runtime_generation);
        assert_ne!(
            runtime.handles.manager_and_root().0.generation(),
            manager_generation
        );
        assert_eq!(
            runtime
                .app
                .state
                .projection
                .root_history()
                .unwrap()
                .messages
                .len(),
            1
        );
        assert_eq!(
            runtime
                .app
                .state
                .projection
                .root_history()
                .unwrap()
                .messages[0]
                .user_text(),
            Some(PERSISTED)
        );
        let history = runtime.handles.history.load();
        assert_eq!(history.messages.len(), 1);
        assert_eq!(history.messages[0].user_text(), Some(PERSISTED));
        assert!(runtime.app.input_box.buffer.value().is_empty());
    });
}

struct GatedQuotaBackend {
    entered: flume::Sender<()>,
    release: flume::Receiver<()>,
    created: Arc<AtomicBool>,
}

impl OffloadBackend for GatedQuotaBackend {
    fn create_new(&self, _name: &str, _bytes: &[u8]) -> io::Result<bool> {
        self.entered.send(()).unwrap();
        self.release.recv().unwrap();
        self.created.store(true, Ordering::SeqCst);
        Ok(true)
    }

    fn total_bytes(&self) -> io::Result<u64> {
        Ok(MAX_OFFLOAD_SESSION_BYTES - u64::from(!self.created.load(Ordering::SeqCst)))
    }

    fn remove_all(&self) -> io::Result<()> {
        Ok(())
    }

    fn path(&self, name: &str) -> PathBuf {
        PathBuf::from(name)
    }
}

#[test]
fn same_id_replacement_serializes_in_flight_offload_put() {
    const OUTGOING: &str = "a";
    const INCOMING: &str = "b";
    let harness = RuntimeHarness::new();
    let mut session = harness.session();
    let (entered_tx, entered_rx) = flume::unbounded();
    let (release_tx, release_rx) = flume::unbounded();
    let created = Arc::new(AtomicBool::new(false));
    let store = Arc::new(OffloadStore::new(Box::new(GatedQuotaBackend {
        entered: entered_tx,
        release: release_rx,
        created: Arc::clone(&created),
    })));
    let prepared = harness
        .ctx()
        .prepare_runtime_with_options(
            session.clone(),
            None,
            PrepareOptions {
                offload: Some(Arc::clone(&store)),
                ..Default::default()
            },
            None,
        )
        .unwrap();
    let mut runtime = prepared.activate(&harness.ctx().model_slot, None).unwrap();
    runtime.activate_deferred();
    session.model = runtime.app.root_config().model.id.clone();
    let outgoing = std::thread::spawn({
        let store = Arc::clone(runtime.handles.offload.as_ref().unwrap());
        move || store.put(OUTGOING)
    });
    entered_rx.recv_timeout(RUNTIME_SHUTDOWN_TIMEOUT).unwrap();
    let replacement = harness
        .ctx()
        .prepare_replacement_runtime(session, None, &runtime)
        .unwrap();
    let old = replace_and_activate(&mut runtime, replacement, &harness.ctx().model_slot).unwrap();
    assert!(Arc::ptr_eq(
        &store,
        runtime.handles.offload.as_ref().unwrap()
    ));
    let incoming = std::thread::spawn({
        let store = Arc::clone(runtime.handles.offload.as_ref().unwrap());
        move || store.put(INCOMING)
    });
    release_tx.send(()).unwrap();
    outgoing.join().unwrap().unwrap();
    assert!(matches!(incoming.join().unwrap(), Err(OffloadError::Quota)));
    assert!(created.load(Ordering::SeqCst));
    release_runtime(old);
    release_runtime(runtime);
}

#[test_case(false; "open_runtime")]
#[test_case(true; "replacement_runtime")]
fn failed_runtime_claim_cannot_rewrite_session_or_approved_plan(replace: bool) {
    use makima_storage::plans::{
        ApprovedPlan, PLAN_STATE_KEY, PLAN_STATE_VERSION, PlanEntry, PlanSlot,
    };
    const OWNER_CONTENT: &str = "written by lock owner";
    const LOSER_CONTENT: &str = "stale losing snapshot";
    const PLAN: &str = "active-approved-plan.md";
    let mut harness = RuntimeHarness::new();
    let prepared = harness.prepare();
    let mut owner = prepared.prepared.stored().unwrap().clone();
    drop(prepared);
    let id = owner.id;
    let root = owner.root_agent_id().unwrap();
    let plan = harness._temp_dir.path().join(PLAN);
    fs::write(&plan, OWNER_CONTENT).unwrap();
    owner.push_message(Message::user(OWNER_CONTENT.into()));
    owner.save(&harness.ctx().storage).unwrap();
    let stored_before = stored_payloads(&harness.ctx().storage, &id);
    let lock = session_lock::claim(&harness.ctx().storage, &id)
        .unwrap()
        .unwrap();
    let mut loser = owner.clone();
    loser.replace_messages(vec![Message::user(LOSER_CONTENT.into())]);
    let view = loser.latest_state().unwrap();
    let mut config = view.scopes[&Some(root)].config.clone().unwrap();
    config.mode = makima_agent::ModeDef::default_for(makima_agent::ModeId::Plan)
        .stored_snapshot(&makima_agent::AgentMode::Plan(plan.clone()));
    let seq = loser
        .state()
        .iter()
        .map(|record| record.seq)
        .chain(loser.agent_revisions().iter().map(|(seq, _)| *seq))
        .max()
        .unwrap()
        + 1;
    loser.push_state(makima_storage::session_state::StoredStateRecord {
        seq,
        agent: Some(root),
        generation: 0,
        change: makima_storage::session_state::StateChange::Config(config),
    });
    let mut plans = PlanSlot::new();
    plans.insert(
        root,
        PlanEntry {
            path: plan.clone(),
            written: true,
            approved: Some(ApprovedPlan {
                content: LOSER_CONTENT.into(),
                sha256: makima_agent::plan_state::content_sha256(LOSER_CONTENT),
            }),
            staged_model: None,
            model_picked: false,
        },
    );
    loser.push_state(makima_storage::session_state::StoredStateRecord {
        seq: seq + 1,
        agent: None,
        generation: 0,
        change: makima_storage::session_state::StateChange::Plugin {
            key: PLAN_STATE_KEY.into(),
            version: PLAN_STATE_VERSION,
            value: Some(serde_json::to_value(plans).unwrap()),
        },
    });
    if replace {
        let current = harness.runtime(harness.session());
        assert!(
            harness
                .ctx()
                .prepare_replacement_runtime(loser, None, &current)
                .is_err()
        );
        release_runtime(current);
    } else {
        assert!(harness.ctx().spawn_active_runtime(loser).is_err());
    }
    assert_eq!(fs::read_to_string(&plan).unwrap(), OWNER_CONTENT);
    assert_eq!(stored_payloads(&harness.ctx().storage, &id), stored_before);
    let storage = harness.shutdown_writer();
    lock.release().unwrap();
    assert_eq!(
        AppSession::load(id, &storage).unwrap().messages()[0].user_text(),
        Some(OWNER_CONTENT)
    );
}

#[test_case(false ; "saved_plan_file")]
#[test_case(true ; "blocked_plan_file")]
fn restored_plan_prepares_saved_path_before_actor_admission(blocked: bool) {
    use makima_storage::plans::{
        ApprovedPlan, PLAN_STATE_KEY, PLAN_STATE_VERSION, PlanEntry, PlanSlot,
    };
    use makima_storage::session_state::{StateChange, StoredStateRecord};

    const PLAN: &str = "restored-plan.md";
    const CONTENT: &str = "approved plan restored before admission";
    let harness = RuntimeHarness::new();
    let prepared = harness.prepare();
    let mut session = prepared.prepared.stored().unwrap().clone();
    let root = session.root_agent_id().unwrap();
    let mut stored = session.latest_state().unwrap().scopes[&Some(root)]
        .config
        .clone()
        .unwrap();
    let path = harness._temp_dir.path().canonicalize().unwrap().join(PLAN);
    if blocked {
        fs::create_dir(&path).unwrap();
    }
    stored.mode = makima_agent::ModeDef::default_for(makima_agent::ModeId::Plan)
        .stored_snapshot(&makima_agent::AgentMode::Plan(path.clone()));
    let seq = session
        .state()
        .iter()
        .map(|record| record.seq)
        .chain(session.agent_revisions().iter().map(|(seq, _)| *seq))
        .max()
        .unwrap()
        + 1;
    session.push_state(StoredStateRecord {
        seq,
        agent: Some(root),
        generation: 0,
        change: StateChange::Config(stored),
    });
    let plans = PlanSlot::from([(
        root,
        PlanEntry {
            path: path.clone(),
            written: true,
            approved: Some(ApprovedPlan {
                content: CONTENT.into(),
                sha256: content_sha256(CONTENT),
            }),
            staged_model: None,
            model_picked: false,
        },
    )]);
    session.push_state(StoredStateRecord {
        seq: seq + 1,
        agent: None,
        generation: 0,
        change: StateChange::Plugin {
            key: PLAN_STATE_KEY.into(),
            version: PLAN_STATE_VERSION,
            value: Some(serde_json::to_value(plans).unwrap()),
        },
    });
    harness.append_fixture(
        &session,
        prepared.lease.as_ref().unwrap().publication_guard(),
    );
    drop(prepared);
    let runtime = harness.runtime(session);
    let config = runtime.config().unwrap();
    if blocked {
        assert!(makima_agent::modes::is_read_only_fallback(&config.mode));
        assert!(runtime.app.state.plan.path().is_none());
    } else {
        assert_eq!(config.mode.plan_path(), Some(path.as_path()));
        assert_eq!(fs::read_to_string(&path).unwrap(), CONTENT);
        assert_eq!(runtime.app.state.plan.path(), Some(path.as_path()));
    }
    smol::block_on(async {
        let (manager, root) = runtime.handles.manager_and_root();
        let target = manager.lookup(root).unwrap();
        let ticket =
            reserve_config_change(ConfigTarget::Live(&target), &runtime.coordinator, None).unwrap();
        ticket
            .commit_change(ConfigChange::ToggleWorkflow)
            .await
            .unwrap();
    });
    let saved = AppSession::load(runtime.id(), &harness.ctx().storage).unwrap();
    let root = saved.root_agent_id().unwrap();
    assert_eq!(
        saved.latest_state().unwrap().scopes[&Some(root)]
            .config
            .as_ref()
            .unwrap()
            .mode
            .id,
        config.mode.id().key()
    );
    assert_eq!(
        saved.latest_state().unwrap().scopes[&Some(root)]
            .config
            .as_ref()
            .unwrap()
            .mode
            .restrict_write_to
            .as_deref(),
        config.mode.plan_path()
    );
    release_runtime(runtime);
}

#[test]
fn prepared_runtime_is_inert_until_activate() {
    let harness = RuntimeHarness::new();
    let target_count = harness.target_count();
    let prepared = harness.prepare();
    let (session_id, _, root_id) = prepared.snapshot();

    assert_eq!(harness.target_count(), target_count);
    assert!(SessionMailbox::notify(session_id, "early".into(), false).is_err());
    assert_eq!(
        prepared.prepared.stored().unwrap().root_agent_id(),
        Some(root_id)
    );
    assert!(prepared.prepared.session().runner_start_is_pending());

    drop(prepared);
}

#[test]
fn activation_publishes_target_mailbox_and_runtime_identities() {
    let harness = RuntimeHarness::new();
    let target_count = harness.target_count();
    let prepared = harness.prepare();
    let (session_id, target_id, root_id) = prepared.snapshot();
    let runtime = prepared.activate(&harness.ctx().model_slot, None).unwrap();
    let (active_manager, active_root_id) = runtime.handles.manager_and_root();

    assert_eq!(harness.target_count(), target_count + 1);
    assert_eq!(runtime.id(), session_id);
    assert_eq!(runtime.app.command_target.id(), target_id);
    assert_eq!(active_manager.root_id().unwrap(), root_id);
    assert_eq!(active_root_id, root_id);
    assert!(runtime.handles.queue.is_empty());
    assert!(SessionMailbox::notify(session_id, "ready".into(), false).is_ok());

    drop(runtime);
    shutdown_manager(&active_manager);
    assert_eq!(harness.target_count(), target_count);
    assert!(SessionMailbox::notify(session_id, "late".into(), false).is_err());
}

#[test_case(false; "fresh_session")]
#[test_case(true; "restored_graph")]
fn runtime_manager_preserves_all_configured_agent_limits(restored: bool) {
    const CONCURRENT: usize = 2;
    const DEPTH: usize = 3;
    const CHILDREN: usize = 5;
    const ACTIVE: usize = 7;
    const RETAINED: usize = 11;
    let mut harness = RuntimeHarness::new();
    let config = &mut harness.ctx.as_mut().unwrap().config;
    config.max_concurrent_agent_turns = CONCURRENT;
    config.max_agent_depth = DEPTH;
    config.max_children_per_agent = CHILDREN;
    config.max_active_agents = ACTIVE;
    config.max_retained_agents = RETAINED;
    let session = if restored {
        interrupted_session(&harness).0
    } else {
        harness.session()
    };
    let runtime = harness.runtime(session);
    let limits = runtime.handles.manager_and_root().0.limits();
    assert_eq!(limits.max_concurrent_agent_turns, CONCURRENT);
    assert_eq!(limits.max_agent_depth, DEPTH);
    assert_eq!(limits.max_children_per_agent, CHILDREN);
    assert_eq!(limits.max_active_agents, ACTIVE);
    assert_eq!(limits.max_retained_agents, RETAINED);
    release_runtime(runtime);
}

fn interrupted_session(harness: &RuntimeHarness) -> (AppSession, AgentId, AgentId, TurnId, TurnId) {
    const CHILD_KEY: &str = "recovered-child";
    const TOOL: &str = "interrupted-tool";
    let mut session = harness.session();
    let root = AgentId::generate();
    let child = AgentId::generate();
    session.bind_root_id(root).unwrap();
    let mut record = session.agents()[&root].clone();
    record.id = child;
    record.parent = Some(root);
    record.depth = 1;
    record.transcript_key = CHILD_KEY.into();
    record.label = Some(CHILD_KEY.into());
    let seq = session.agent_revisions().last().unwrap().0 + 1;
    record.created_seq = seq;
    record.updated_seq = seq;
    session.push_agent_revision(seq, record);
    let tool_call = Message {
        role: makima_providers::Role::Assistant,
        content: vec![makima_providers::ContentBlock::ToolUse {
            id: TOOL.into(),
            name: TOOL.into(),
            input: json!({}),
            thought_signature: None,
        }],
        ..Default::default()
    };
    session.replace_messages(vec![tool_call.clone()]);
    session.replace_journal_histories(&[(child, HistorySnapshot::new(vec![tool_call]))].into());
    let root_turn = TurnId::generate();
    let child_turn = TurnId::generate();
    for (offset, agent, turn) in [(1, root, root_turn), (2, child, child_turn)] {
        session.push_state(makima_storage::session_state::StoredStateRecord {
            seq: seq + offset,
            agent: Some(agent),
            generation: 0,
            change: makima_storage::session_state::StateChange::Admitted {
                turn,
                origin: makima_storage::session_state::StoredTurnOrigin::User,
            },
        });
    }
    (session, root, child, root_turn, child_turn)
}

#[test_case(false; "startup")]
#[test_case(true; "replacement")]
fn recovery_preserves_pending_turns_before_activation(replace: bool) {
    const DRAFT: &str = "unsent draft";
    let harness = RuntimeHarness::new();
    let outgoing = replace.then(|| harness.runtime(harness.session()));
    let (mut session, root, child, root_turn, child_turn) = interrupted_session(&harness);
    session.meta.input_draft = Some(DRAFT.into());
    session.save(&harness.ctx().storage).unwrap();
    let session_id = session.id;
    let prepared = harness.ctx().prepare_runtime(session).unwrap();
    assert!(prepared.prepared.session().runner_start_is_pending());
    let bootstrap = AppSession::load(session_id, &harness.ctx().storage).unwrap();
    assert_eq!(bootstrap.root_agent_id(), Some(root));
    const NOT_ACTIVATED: &str = "must not enter unpublished mailbox";
    assert!(SessionMailbox::notify(session_id, NOT_ACTIVATED.into(), false).is_err());
    let prepared_history = prepared.prepared.stored().unwrap().history_snapshot();
    let mut runtime = if outgoing.is_some() {
        prepared
            .activate_replacing(&harness.ctx().model_slot, None)
            .unwrap_or_else(|(error, _)| panic!("{error}"))
    } else {
        prepared.activate(&harness.ctx().model_slot, None).unwrap()
    };
    assert!(runtime.handles.runner_start_is_pending());
    let loaded = AppSession::load(session_id, &harness.ctx().storage).unwrap();
    let view = loaded.latest_state().unwrap();
    for (agent, turn) in [(root, root_turn), (child, child_turn)] {
        let scope = &view.scopes[&Some(agent)];
        assert!(scope.results.is_empty());
        assert!(scope.admitted.contains_key(&turn));
    }
    assert_eq!(
        loaded
            .messages()
            .last()
            .unwrap()
            .content
            .iter()
            .filter(|block| matches!(block, makima_providers::ContentBlock::ToolUse { .. }))
            .count(),
        1
    );
    let child_key = &loaded.agents()[&child].transcript_key;
    assert_eq!(
        loaded
            .subagent_history_snapshot(child_key)
            .unwrap()
            .messages
            .last()
            .unwrap()
            .content
            .iter()
            .filter(|block| matches!(block, makima_providers::ContentBlock::ToolUse { .. }))
            .count(),
        1
    );
    let (manager, root_id) = runtime.handles.manager_and_root();
    assert_eq!(root_id, root);
    assert!(manager.actor(root).is_ok());
    assert!(manager.actor(child).is_err());
    assert_eq!(manager.node(child).unwrap().parent_id, Some(root));
    let history = runtime.handles.history.load_full();
    assert_eq!(history.epoch, prepared_history.epoch);
    assert_eq!(history.messages, prepared_history.messages);
    assert_eq!(history.messages, loaded.history_snapshot().messages);
    assert!(Arc::ptr_eq(&history.messages, &prepared_history.messages));
    assert!(runtime.handles.queue.is_empty());
    runtime.activate_deferred();
    assert_eq!(loaded.meta.input_draft.as_deref(), Some(DRAFT));
    assert_eq!(runtime.app.input_box.buffer.value(), DRAFT);
    assert_eq!(
        manager
            .actor(root)
            .unwrap()
            .latest_ticket()
            .unwrap()
            .turn_id(),
        root_turn
    );
    release_runtime(runtime);
    if let Some(outgoing) = outgoing {
        release_runtime(outgoing);
    }
}

#[test]
fn owned_existing_runtime_reloads_checkpoint_before_identity_history_and_config() {
    use makima_storage::session_state::{StateChange, StoredStateRecord};
    const STALE_TEXT: &str = "stale preloaded history";
    const CURRENT_TEXT: &str = "final checkpoint after teardown";
    const CURRENT_DRAFT: &str = "latest saved draft";
    let harness = RuntimeHarness::new();
    let prepared = harness.prepare();
    let mut current = prepared.prepared.stored().unwrap().clone();
    drop(prepared);
    current.replace_messages(vec![Message::user(STALE_TEXT.into())]);
    current.save(&harness.ctx().storage).unwrap();
    let stale = AppSession::load(current.id, &harness.ctx().storage).unwrap();
    let lease = claim_lock(&harness.ctx().storage, &current.id).unwrap();
    let root = current.root_agent_id().unwrap();
    let mut config = current.latest_state().unwrap().scopes[&Some(root)]
        .config
        .clone()
        .unwrap();
    config.workflow = true;
    current.push_state(StoredStateRecord {
        seq: current.next_state_seq(),
        agent: Some(root),
        generation: 1,
        change: StateChange::Config(config),
    });
    current.replace_messages(vec![Message::user(CURRENT_TEXT.into())]);
    current.meta.input_draft = Some(CURRENT_DRAFT.into());
    current.save(&harness.ctx().storage).unwrap();
    lease.release().unwrap();
    let prepared = harness.ctx().prepare_runtime(stale).unwrap();
    let recovered = prepared.prepared.stored().unwrap();
    assert_eq!(recovered.root_agent_id(), Some(root));
    assert_eq!(recovered.messages().len(), 1);
    assert_eq!(
        serde_json::to_value(recovered.messages()).unwrap(),
        serde_json::to_value(current.messages()).unwrap()
    );
    assert_eq!(recovered.meta.input_draft.as_deref(), Some(CURRENT_DRAFT));
    assert!(prepared.app.app.root_config().workflow);
    let runtime = prepared.activate(&harness.ctx().model_slot, None).unwrap();
    let loaded = AppSession::load(current.id, &harness.ctx().storage).unwrap();
    assert_eq!(
        serde_json::to_value(loaded.messages()).unwrap(),
        serde_json::to_value(current.messages()).unwrap()
    );
    release_runtime(runtime);
}

#[test_case(true; "matching_provider")]
#[test_case(false; "stale_provider")]
fn owned_existing_runtime_keeps_only_a_provider_matching_the_startup_checkpoint(matching: bool) {
    const STALE_SPEC: &str = "openai/stale-startup-provider";
    let harness = RuntimeHarness::new();
    let mut session = harness.session();
    session.save(&harness.ctx().storage).unwrap();
    let supplied = PreparedProvider {
        model: if matching {
            harness.ctx().model_slot.load().model.clone()
        } else {
            Model::from_id(model_id(STALE_SPEC))
        },
        provider: Arc::new(FocusedProvider),
    };
    let provider = if matching {
        Arc::clone(&supplied.provider)
    } else {
        Arc::clone(&harness.ctx().model_slot.load().provider) as Arc<dyn Provider>
    };
    let prepared = harness
        .ctx()
        .prepare_runtime_with_provider(session, Some(supplied))
        .unwrap();
    match prepared.provider.as_ref() {
        Some(retained) => {
            assert!(matching);
            assert_eq!(retained.provider.key_count(), provider.key_count());
        }
        None => assert!(!matching),
    }
    let tracked = Arc::clone(&prepared.model_slot.load().provider) as Arc<dyn Provider>;
    let config = prepared.app.app.root_config();
    assert!(Arc::ptr_eq(&config.provider, &tracked));
    assert_eq!(config.provider.key_count(), provider.key_count());
}

#[test_case(false; "authoritative_model")]
#[test_case(true; "explicit_startup_model")]
fn owned_existing_runtime_discards_provider_prepared_from_stale_checkpoint(explicit: bool) {
    use makima_storage::session_state::{StateChange, StoredStateRecord};
    let mut harness = RuntimeHarness::new();
    let prepared = harness.prepare();
    let mut current = prepared.prepared.stored().unwrap().clone();
    let stale = AppSession::load(current.id, &harness.ctx().storage).unwrap();
    let root = current.root_agent_id().unwrap();
    let latest_model = Model::from_id(ModelId::new("openai", "authoritative-checkpoint"));
    let startup = harness.ctx().model_slot.load().model.id.clone();
    harness.ctx.as_mut().unwrap().initial_model_override = explicit;
    let stale_model = Model::from_id(ModelId::new("openai", "stale-preparation"));
    let expected = latest_model.id.clone();
    let mut config = current.latest_state().unwrap().scopes[&Some(root)]
        .config
        .clone()
        .unwrap();
    config.model = expected.clone();
    current.push_state(StoredStateRecord {
        seq: current.next_state_seq(),
        agent: Some(root),
        generation: 1,
        change: StateChange::Config(config),
    });
    harness.append_fixture(
        &current,
        prepared.lease.as_ref().unwrap().publication_guard(),
    );
    drop(prepared);
    let (requested, requests) = flume::unbounded();
    let storage = harness.ctx().storage.clone();
    let id = current.id;
    harness.ctx.as_mut().unwrap().prepare_provider = sync_preparer(move |model| {
        assert!(session_lock::claim(&storage, &id).unwrap().is_none());
        requested.send(model.id.clone()).unwrap();
        Ok(PreparedProvider {
            model,
            provider: Arc::new(StubProvider),
        })
    });
    let prepared = harness
        .ctx()
        .prepare_runtime_with_provider(
            stale,
            (!explicit).then(|| PreparedProvider {
                model: stale_model,
                provider: Arc::new(StubProvider),
            }),
        )
        .unwrap();
    if explicit {
        assert!(requests.is_empty());
        assert_eq!(prepared.app.app.root_config().model.id, startup);
    } else {
        assert_eq!(requests.try_recv().unwrap(), expected);
        assert!(requests.is_empty());
        assert_eq!(prepared.app.app.root_config().model.id, expected);
        assert_eq!(prepared.provider.as_ref().unwrap().model.id, expected);
    }
    let selected = if explicit { startup } else { expected };
    let runtime = prepared.activate(&harness.ctx().model_slot, None).unwrap();
    assert_eq!(runtime.config().unwrap().model.id, selected);
    let saved = AppSession::load(current.id, &harness.ctx().storage).unwrap();
    assert_eq!(
        saved.latest_state().unwrap().scopes[&Some(root)]
            .config
            .as_ref()
            .unwrap()
            .model,
        selected
    );
    release_runtime(runtime);
}

#[test_case(true; "loaded_checkpoint")]
#[test_case(false; "saved_origin_checkpoint")]
fn owned_existing_runtime_rejects_deleted_empty_preloaded_checkpoint(reload: bool) {
    let harness = RuntimeHarness::new();
    let mut session = harness.session();
    session.save(&harness.ctx().storage).unwrap();
    let stale = if reload {
        AppSession::load(session.id, &harness.ctx().storage).unwrap()
    } else {
        session.clone()
    };
    assert!(stale.messages().is_empty());
    assert!(stale.agents().is_empty());
    assert!(stale.checkpoint_required());
    AppSession::delete(session.id, &harness.ctx().storage).unwrap();
    assert!(harness.ctx().prepare_runtime(stale).is_err());
    assert!(matches!(
        AppSession::load(session.id, &harness.ctx().storage),
        Err(SessionError::Storage(StorageError::NotFound(_)))
    ));
    assert!(
        session_lock::claim(&harness.ctx().storage, &session.id)
            .unwrap()
            .is_some()
    );
}

#[test]
fn owned_existing_runtime_does_not_replace_a_corrupt_checkpoint_with_preloaded_state() {
    let harness = RuntimeHarness::new();
    let mut session = harness.session();
    session.save(&harness.ctx().storage).unwrap();
    let stale = AppSession::load(session.id, &harness.ctx().storage).unwrap();
    const CORRUPT: &str = "not a session checkpoint";
    const CORRUPT_KIND: &str = "corrupt";
    let storage = &harness.ctx().storage;
    let store = storage.store().unwrap();
    let id = session.id.to_string();
    let lease = session_lock::claim(storage, &session.id).unwrap().unwrap();
    let base_ord = store.journal_head(&id).unwrap().unwrap().next_ord;
    let corrupt = || RecordIn {
        kind: CORRUPT_KIND.into(),
        payload: CORRUPT.into(),
    };
    store
        .append(lease.lease(), &id, base_ord, vec![corrupt(), corrupt()])
        .unwrap();
    lease.release().unwrap();
    let corrupted = stored_payloads(storage, &session.id);
    assert!(harness.ctx().prepare_runtime(stale).is_err());
    assert_eq!(stored_payloads(storage, &session.id), corrupted);
    assert!(session_lock::claim(storage, &session.id).unwrap().is_some());
}

#[test]
fn unsaved_runtime_keeps_transient_seed_without_checkpoint_reload() {
    const DRAFT: &str = "unsaved draft";
    let harness = RuntimeHarness::new();
    let mut session = harness.session();
    session.meta.input_draft = Some(DRAFT.into());
    let id = session.id;
    let prepared = harness.ctx().prepare_runtime(session).unwrap();
    assert_eq!(
        prepared
            .prepared
            .stored()
            .unwrap()
            .meta
            .input_draft
            .as_deref(),
        Some(DRAFT)
    );
    assert!(AppSession::load(id, &harness.ctx().storage).is_err());
}

#[test]
fn recovery_restores_durable_root_config_instead_of_legacy_metadata() {
    use makima_storage::session_state::{StateChange, StoredStateRecord};

    const DIRECTORY: &str = "durable-cwd";
    const LABEL: &str = "stored build";
    const PROMPT: &str = "stored mode prompt";
    const TOOL: &str = "read";
    let mut harness = RuntimeHarness::new();
    let mut model = harness.ctx().model_slot.load().model.clone();
    model.fast_support = Some(FastSupport::Supported);
    harness.ctx.as_mut().unwrap().model_slot = ProviderSlot::new(model, Arc::new(StubProvider)).0;
    let prepared = harness.prepare();
    let mut session = prepared.prepared.stored().unwrap().clone();
    let root = session.root_agent_id().unwrap();
    let mut stored = session.latest_state().unwrap().scopes[&Some(root)]
        .config
        .clone()
        .unwrap();
    let cwd = harness._temp_dir.path().join(DIRECTORY);
    fs::create_dir(&cwd).unwrap();
    stored.cwd = cwd.to_string_lossy().into_owned();
    stored.fast = true;
    stored.workflow = true;
    stored.thinking = Some(DomainThinkingConfig::Off.into());
    stored.mode.label = LABEL.into();
    stored.mode.system_prompt = Some(PROMPT.into());
    stored.mode.tools = Some(vec![TOOL.into()]);
    let seq = session.state().last().unwrap().seq + 1;
    session.push_state(StoredStateRecord {
        seq,
        agent: Some(root),
        generation: 1,
        change: StateChange::Config(stored.clone()),
    });
    session.set_cwd(stored.cwd.clone());
    harness.append_fixture(
        &session,
        prepared.lease.as_ref().unwrap().publication_guard(),
    );
    drop(prepared);

    harness.ctx.as_mut().unwrap().workspace_cwd = stored.cwd.clone();
    let runtime = harness.runtime(session);
    let config = runtime.config().unwrap();
    assert_eq!(config.context.cwd(), cwd);
    assert!(config.fast);
    assert!(config.workflow);
    assert_eq!(config.thinking, DomainThinkingConfig::Off);
    assert_eq!(
        config
            .mode_def
            .as_ref()
            .unwrap()
            .stored_snapshot(&config.mode),
        stored.mode
    );
    assert_eq!(*runtime.handles.cwd_slot().load_full(), cwd);
    assert_eq!(runtime.app.state.projection.cwd(), stored.cwd);
    let loaded = AppSession::load(runtime.id(), &harness.ctx().storage).unwrap();
    stored.options = runtime.coordinator.read().options().config_values();
    stored.compaction = Some(makima_config::DEFAULT_COMPACTION_STRATEGY.into());
    assert_eq!(
        loaded.latest_state().unwrap().scopes[&Some(root)]
            .config
            .as_ref(),
        Some(&stored)
    );
    release_runtime(runtime);
}

#[test_case(false; "startup")]
#[test_case(true; "replacement")]
fn recovery_publication_failure_does_not_expose_runtime(replace: bool) {
    let (finished, completion) = flume::bounded(1);
    let worker = std::thread::spawn(move || {
        const NOT_EXPOSED: &str = "not exposed";
        let harness = RuntimeHarness::new();
        let mut current = replace.then(|| harness.runtime(harness.session()));
        let (mut session, _, _, _, _) = interrupted_session(&harness);
        session.save(&harness.ctx().storage).unwrap();
        let session_id = session.id;
        let prepared = harness.ctx().prepare_runtime(session).unwrap();
        let target_count = harness.target_count();
        let bootstrap = stored_payloads(&harness.ctx().storage, &session_id);
        smol::block_on(bounded_session_op(
            async {
                prepared
                    .prepared
                    .writer()
                    .unwrap()
                    .close()
                    .await
                    .map_err(|error| error.to_string())
            },
            PUMP_TIMEOUT,
        ))
        .expect("closing recovery writer timed out");
        if let Some(current) = current.as_mut() {
            let identity = current.handles.identity();
            assert!(replace_and_activate(current, prepared, &harness.ctx().model_slot).is_err());
            assert_eq!(current.handles.identity(), identity);
            assert!(matches!(
                current.session_lock,
                Some(SessionLockState::Held(_))
            ));
        } else {
            assert!(prepared.activate(&harness.ctx().model_slot, None).is_err());
        }
        assert_eq!(harness.target_count(), target_count);
        assert!(SessionMailbox::notify(session_id, NOT_EXPOSED.into(), false).is_err());
        assert_eq!(
            stored_payloads(&harness.ctx().storage, &session_id),
            bootstrap
        );
        let lock = claim_lock(&harness.ctx().storage, &session_id).unwrap();
        lock.release().unwrap();
        if let Some(current) = current {
            release_runtime(current);
        }
        finished.send(()).unwrap();
    });
    completion
        .recv_timeout(SESSION_OP_TIMEOUT + PUMP_TIMEOUT)
        .expect("recovery publication failure cleanup did not finish");
    worker.join().unwrap();
}

#[test]
fn recovery_failure_stop_rejects_submissions_and_mailbox_runs() {
    const FAILURE: &str = RECOVERY_ACTIVATION_FAILED;
    const PROMPT: &str = "must not be admitted";
    let harness = RuntimeHarness::new();
    let mut runtime = harness.runtime(harness.session());
    let (manager, root) = runtime.handles.manager_and_root();
    let actor = manager.actor(root).unwrap();
    stop_runtime_after_recovery_failure(&mut runtime, FAILURE);
    assert!(runtime.lock_lost);
    assert!(!runtime.quiescent());
    assert!(runtime.submit_text(PROMPT.into()).is_err());
    assert!(runtime.handles.queue.is_empty());
    assert!(actor.latest_ticket().is_none());
    assert_eq!(
        actor.snapshot().lifecycle,
        makima_agent::ActorLifecycle::Closed
    );
    assert_eq!(runtime.app.exit_request, ExitRequest::Error);
    release_runtime(runtime);
}

#[test]
fn guard_loss_after_successful_replacement_initialization_fails_closed() {
    const PROMPT: &str = "must not run after guard loss";
    let harness = RuntimeHarness::new();
    let mut runtime = harness.runtime(harness.session_with_message());
    let session_id = runtime.id();
    let generation = runtime.generation;
    let old_actor = runtime
        .handles
        .manager_and_root()
        .0
        .actor(runtime.handles.manager_and_root().1)
        .unwrap();
    let mut prepared = harness
        .ctx()
        .prepare_replacement_runtime(
            AppSession::load(session_id, &harness.ctx().storage).unwrap(),
            None,
            &runtime,
        )
        .unwrap();
    let target = prepared.app.command_target_id();
    let target_count = harness.target_count();
    let startup_provider = harness.ctx().model_slot.load().provider.identity();
    let (entered, entering) = flume::bounded(1);
    let (release, released) = flume::bounded(1);
    prepared.before_publish = Some(Box::new(move || {
        entered.send(()).unwrap();
        released.recv().unwrap();
        Ok(())
    }));
    let storage = harness.ctx().storage.clone();
    let observer = std::thread::spawn(move || {
        entering.recv_timeout(RUNTIME_SHUTDOWN_TIMEOUT).unwrap();
        hand_lease_to_another_process(&storage, &session_id);
        release.send(()).unwrap();
    });
    let result = replace_and_activate(&mut runtime, prepared, &harness.ctx().model_slot);
    observer.join().unwrap();
    let error = result
        .err()
        .expect("guard loss must reject activation commit");
    assert!(error.contains(LOCK_LOST_REPLACEMENT_ERR), "{error}");
    assert_eq!(runtime.generation, generation);
    assert_ne!(runtime.app.command_target.id(), target);
    assert_eq!(harness.target_count(), target_count);
    assert_eq!(
        harness.ctx().model_slot.load().provider.identity(),
        startup_provider
    );
    assert!(runtime.lock_lost);
    assert_eq!(runtime.app.exit_request, ExitRequest::Error);
    assert!(!runtime.quiescent());
    assert!(runtime.submit_text(PROMPT.into()).is_err());
    assert_eq!(
        old_actor.snapshot().lifecycle,
        makima_agent::ActorLifecycle::Closed
    );
    assert!(SessionCoordinatorHandle::resolve(session_id).is_err());
    assert!(SessionMailbox::notify(session_id, PROMPT.into(), false).is_err());
    release_runtime(runtime);
}

#[test]
fn failed_same_session_initialization_keeps_current_runtime() {
    const FAILURE: &str = "replacement root activation failed";
    let harness = RuntimeHarness::new();
    let mut runtime = harness.runtime(harness.session_with_message());
    let before = runtime.handles.identity();
    let session = AppSession::load(runtime.id(), &harness.ctx().storage).unwrap();
    let mut prepared = harness
        .ctx()
        .prepare_replacement_runtime(session, None, &runtime)
        .unwrap();
    let (entered, entering) = flume::bounded(1);
    let (release, released) = flume::bounded(1);
    prepared.before_publish = Some(Box::new(move || {
        entered.send(()).unwrap();
        released.recv().unwrap();
        Err(FAILURE.into())
    }));
    let observer = std::thread::spawn(move || {
        entering.recv_timeout(RUNTIME_SHUTDOWN_TIMEOUT).unwrap();
        release.send(()).unwrap();
    });
    let error = replace_and_activate(&mut runtime, prepared, &harness.ctx().model_slot)
        .err()
        .expect("initialization must fail");
    observer.join().unwrap();
    assert!(error.contains(FAILURE), "{error}");
    assert_eq!(runtime.handles.identity(), before);
    assert!(!runtime.lock_lost);
    harness.persist_runtime(&mut runtime);
    release_runtime(runtime);
}

#[test]
fn replacement_restore_effects_activate_once_after_publication() {
    const TOOL_ID: &str = "restored-tool";
    const TOOL_NAME: &str = "test_tool";
    const TOOL_RESULT: &str = "saved output";
    const HEADER: &str = "restored header";
    const DRAFT: &str = "restored draft";
    with_event_loop_runtime(
        |harness| {
            let mut session = harness.session();
            session.push_message(Message {
                role: Role::Assistant,
                content: vec![ContentBlock::tool_use(TOOL_ID, TOOL_NAME, json!({}))],
                ..Default::default()
            });
            session.push_message(Message {
                role: Role::User,
                content: vec![ContentBlock::ToolResult {
                    tool_use_id: TOOL_ID.into(),
                    content: TOOL_RESULT.into(),
                    is_error: false,
                }],
                ..Default::default()
            });
            session.meta.input_draft = Some(DRAFT.into());
            let prepared = harness.ctx().prepare_runtime(session).unwrap();
            prepared.activate(&harness.ctx().model_slot, None).unwrap()
        },
        |event_loop| {
            let (_input_tx, input_rx) = flume::unbounded();
            event_loop.input = InputReader::from_receiver(input_rx);
            let runtime = &mut event_loop.sessions[0];
            assert!(runtime.handles.queue.is_empty());
            assert!(runtime.restore_pending);
            let header = BufferSnapshot::plain_text(HEADER.into());
            runtime
                .app
                .restore_event_tx
                .as_ref()
                .unwrap()
                .send(AgentEvent::ToolHeaderSnapshot {
                    call: TOOL_ID.into(),
                    snapshot: header.clone(),
                    theme_gen: None,
                    agent: None,
                })
                .unwrap();
            runtime.activate_deferred();
            runtime.activate_deferred();

            assert!(runtime.handles.queue.is_empty());
            assert_eq!(runtime.app.input_box.buffer.value(), DRAFT);
            let (manager, root_id) = runtime.handles.manager_and_root();
            assert!(manager.actor(root_id).unwrap().latest_ticket().is_none());
            assert!(!runtime.restore_pending);
            assert!(runtime.app.chats[0].has_tool(TOOL_ID));
            while let Some(wake) = event_loop.next_wake(Duration::ZERO) {
                let restored = matches!(&wake, Wake::Agent(0, event)
                        if matches!(&event.event, AgentEvent::ToolHeaderSnapshot { call, .. } if call.id == TOOL_ID));
                event_loop.handle_wake(wake).unwrap();
                if restored {
                    break;
                }
            }
            let tool = event_loop.sessions[0].app.chats[0].message_at(0).unwrap();
            assert_eq!(tool.render_header.as_ref(), Some(&header));
        },
    );
}

#[test]
fn empty_history_replacement_restores_and_checkpoints_draft() {
    const DRAFT: &str = "first prompt";

    let harness = RuntimeHarness::new();
    let mut session = harness.session();
    session.meta.input_draft = Some(DRAFT.into());
    session.set_parent(Some(ParentLink {
        session: MakimaId::generate(),
        message: None,
    }));
    let prepared = harness.ctx().prepare_runtime(session).unwrap();
    let mut runtime = prepared.activate(&harness.ctx().model_slot, None).unwrap();

    assert!(runtime.restore_pending);
    runtime.activate_deferred();
    assert_eq!(runtime.app.input_box.buffer.value(), DRAFT);

    assert_eq!(runtime.app.state.projection.draft(None), Some(DRAFT));
    smol::block_on(runtime.handles.manager_and_root().0.journal().flush()).unwrap();
    let stored = AppSession::load(runtime.id(), &harness.ctx().storage).unwrap();
    assert_eq!(stored.meta.input_draft.as_deref(), Some(DRAFT));

    release_runtime(runtime);
}

#[test]
fn one_manager_per_runtime() {
    let harness = RuntimeHarness::new();
    let first = harness.runtime(harness.session());
    let second = harness.runtime(harness.session());
    for runtime in [&first, &second] {
        let (manager, root_id) = runtime.handles.manager_and_root();
        let (again, _) = runtime.handles.manager_and_root();
        assert_eq!(manager.generation(), again.generation());
        assert_eq!(manager.root_id().unwrap(), root_id);
    }
    let (first_manager, _) = first.handles.manager_and_root();
    let (second_manager, _) = second.handles.manager_and_root();
    assert_ne!(first_manager.generation(), second_manager.generation());

    release_runtime(first);
    release_runtime(second);
}

#[test]
fn empty_replacement_loads_session_permission_rules_during_preparation() {
    let harness = RuntimeHarness::new();
    let current = harness.runtime(harness.session());
    current.app.permissions.apply_decision(
        &makima_config::ToolKey::native("bash"),
        &["cargo test".into()],
        &PermissionAnswer::AllowSession,
    );
    let mut replacement = harness.session();
    replacement.meta.session_rules = current.app.permissions.snapshot().stored_rules();
    assert!(replacement.messages().is_empty());

    let prepared = harness.ctx().prepare_runtime(replacement).unwrap();

    assert!(
        prepared
            .app
            .session_rule_allows(&makima_config::ToolKey::native("bash"), "cargo test")
    );
    drop(prepared);
    release_runtime(current);
}

#[test_case(false ; "same_session")]
#[test_case(true ; "reset")]
fn replacement_preserves_unsaved_input_history(reset: bool) {
    const PROMPT: &str = "not saved to disk";

    let harness = RuntimeHarness::new();
    let session = harness.session();
    let mut runtime = harness.runtime(session.clone());
    runtime.app.input_box.set_input(PROMPT.into());
    assert_eq!(runtime.app.input_box.submit().unwrap().text, PROMPT);
    let replacement = if reset { harness.session() } else { session };
    let prepared = harness
        .ctx()
        .prepare_replacement_runtime(replacement, None, &runtime)
        .unwrap();

    let old = replace_and_activate(&mut runtime, prepared, &harness.ctx().model_slot).unwrap();
    runtime.app.input_box.history_up();

    assert_eq!(runtime.app.input_box.buffer.value(), PROMPT);
    release_runtime(old);
    release_runtime(runtime);
}

/// What brings a dormant subagent back.
#[derive(Clone, Copy, PartialEq)]
enum Reactivation {
    LuaSend,
    TypedInput,
    InputClearedWhileWaking,
    WakingCommand,
    WakingKey,
}

#[test_case(Reactivation::LuaSend, false; "lua_send")]
#[test_case(Reactivation::TypedInput, false; "typed_input")]
#[test_case(Reactivation::TypedInput, true; "typed_input_with_another_chat_in_front")]
#[test_case(Reactivation::InputClearedWhileWaking, false; "typed_input_cleared_while_waking")]
#[test_case(Reactivation::WakingCommand, false; "command_that_wakes_its_agent")]
#[test_case(Reactivation::WakingCommand, true; "command_that_wakes_its_agent_with_another_chat_in_front")]
#[test_case(Reactivation::WakingKey, false; "key_that_wakes_its_agent")]
#[test_case(Reactivation::WakingKey, true; "key_that_wakes_its_agent_with_another_chat_in_front")]
fn reactivation_persists_plan_fallback_before_first_provider_call(
    by: Reactivation,
    switched_while_waking: bool,
) {
    use makima_agent::manager::{AgentResidency, GraphLifecycle};
    use makima_agent::tools::ToolAudience;
    use makima_storage::session_state::{
        SessionStateView, StateChange, StoredAgentSpec, StoredModeCeiling, StoredStateRecord,
    };

    const PLUGIN: &str = "tui-reactivation-fallback";
    const COMMAND: &str = "/reactivate-plan-child";
    const ROOT_DRAFT: &str = "typed for the root meanwhile";
    const CHILD: &str = "saved-plan-child";
    const OBSERVED: &str = "reactivated child exposes read-only";
    const READ_ONLY: &str = "recovery_read_only";
    const PLAN: &str = "plan";
    const INPUT: &str = "continue the saved child";
    const WAKING_COMMAND: &str = "/continue-this-agent";

    struct DiskConfigProvider {
        storage: StateDir,
        session: MakimaId,
        requests: flume::Sender<Result<SessionStateView, String>>,
    }

    impl Provider for DiskConfigProvider {
        fn stream_message<'a>(
            &'a self,
            _model: &'a Model,
            _messages: &'a [Message],
            _system: &'a str,
            _tools: &'a serde_json::Value,
            _event_tx: &'a flume::Sender<makima_providers::ProviderEvent>,
            _opts: makima_providers::ModelSettings,
            _session_id: Option<&'a SessionRef>,
            _invocation: &'a Invocation,
            _delivery: RequestDelivery,
        ) -> makima_providers::provider::BoxFuture<
            'a,
            Result<makima_providers::StreamResponse, makima_providers::AgentError>,
        > {
            Box::pin(async move {
                let saved = AppSession::load(self.session, &self.storage)
                    .and_then(|session| session.latest_state())
                    .map_err(|error| error.to_string());
                self.requests.send(saved).unwrap();
                std::future::pending().await
            })
        }
    }

    let child = AgentId::generate();
    let providers = Arc::new(makima_providers::test_util::offline_registry(vec![(
        crate::components::TEST_MODEL_PROVIDER,
        vec![makima_providers::ModelInfo::id_only(
            crate::components::test_model().id.id.to_string(),
        )],
    )]));
    with_event_loop_runtime_providers(
        &providers,
        |harness| {
            let prepared = harness.prepare();
            let mut session = prepared.prepared.stored().unwrap().clone();
            let root = session.root_agent_id().unwrap();
            let mut stored = session.latest_state().unwrap().scopes[&Some(root)]
                .config
                .clone()
                .unwrap();
            let plan = harness._temp_dir.path().join(CHILD);
            fs::create_dir(&plan).unwrap();
            stored.mode =
                ModeDef::default_for(ModeId::Plan).stored_snapshot(&AgentMode::Plan(plan));
            let seq = session
                .state()
                .iter()
                .map(|record| record.seq)
                .chain(session.agent_revisions().iter().map(|(seq, _)| *seq))
                .max()
                .unwrap()
                + 1;
            let mut record = session.agents()[&root].clone();
            record.id = child;
            record.parent = Some(root);
            record.depth = 1;
            record.transcript_key = CHILD.into();
            record.label = Some(CHILD.into());
            record.created_seq = seq;
            record.updated_seq = seq;
            record.spec = Some(StoredAgentSpec {
                model: Default::default(),
                system: String::new(),
                replace_system: false,
                tools: Vec::new(),
                audience: ToolAudience::MAIN.name().unwrap().into(),
                mcp: false,
                output_schema: None,
                name: Some(CHILD.into()),
                silent: true,
                auto_deliver: false,
                inherit_provider: false,
                mode_ceiling: StoredModeCeiling {
                    restrict_write_to: None,
                    tools: None,
                },
                plugin: Some(PLUGIN.into()),
                fork: None,
            });
            session.push_agent_revision(seq, record);
            session.push_state(StoredStateRecord {
                seq: seq + 1,
                agent: Some(child),
                generation: 0,
                change: StateChange::Config(stored),
            });
            harness.append_fixture(
                &session,
                prepared.lease.as_ref().unwrap().publication_guard(),
            );
            drop(prepared);
            harness.runtime(session)
        },
        |event_loop| {
            let runtime = &event_loop.sessions[0];
            let session = runtime.id();
            let (manager, root) = runtime.handles.manager_and_root();
            let root_config = runtime.config().unwrap();
            let before = AppSession::load(session, &event_loop.ctx.storage)
                .unwrap()
                .latest_state()
                .unwrap();
            assert_eq!(
                before.scopes[&Some(child)].config.as_ref().unwrap().mode.id,
                PLAN
            );
            let node = manager.node(child).unwrap();
            assert_eq!(node.graph_lifecycle, GraphLifecycle::Dormant);
            assert_eq!(node.residency, AgentResidency::Dormant);
            let (requests, received) = flume::unbounded();
            let provider: Arc<dyn Provider> = Arc::new(DiskConfigProvider {
                storage: event_loop.ctx.storage.clone(),
                session,
                requests,
            });
            let command_runtime = Arc::clone(&event_loop.ctx.command_runtime);
            let app = &mut event_loop.sessions[0].app;
            app.command_target = command_runtime.bind_target();
            app.command_runtime = Arc::clone(&command_runtime);
            let host = PluginHost::with_session_provider_preparer(
                BUNDLE,
                Arc::new(ToolRegistry::new()),
                command_runtime.registry.clone(),
                false,
                Arc::new(makima_lua::test_support::InMemoryFs::new()),
                Some(event_loop.ctx.storage.path().to_path_buf()),
                Some(Arc::new(move |model| Ok((model, Arc::clone(&provider))))),
                makima_lua::ui_sink::HostUi::Frontend,
            )
            .unwrap();
            host.event_handle()
                .install_orchestration_services(event_loop.orchestration.clone());
            host.load_source(
                PLUGIN,
                &format!(
                    r#"
                        makima.api.register_command({{
                            name = "{COMMAND}", tui_only = false,
                            handler = function(_, ctx)
                                local child = assert(makima.agent.get(ctx, "{child}"))
                                assert(not child:is_live())
                                assert(assert(child:config(ctx)).mode == "{PLAN}")
                                local ticket, err = child:send(ctx, "{INPUT}", {{ when = "idle" }})
                                assert(ticket, err)
                                assert(child:is_live())
                                assert(assert(child:config(ctx)).mode == "{READ_ONLY}")
                                makima.notify("{OBSERVED}")
                            end,
                        }})
                        local function continue(_, ctx)
                            local agent = assert(ctx:agent())
                            assert(agent:id() == "{child}" and agent:is_live())
                            assert(agent:send(ctx, "{INPUT}", {{ when = "idle" }}))
                        end
                        makima.api.register_command({{
                            name = "{WAKING_COMMAND}", tui_only = true, wakes_agent = true,
                            handler = continue,
                        }})
                        makima.keymap.set("n", "<C-y>", continue, {{ wakes_agent = true }})
                        "#
                ),
            )
            .unwrap();
            event_loop.sync_orchestration();
            assert!(received.is_empty());
            if by != Reactivation::LuaSend {
                let app = &mut event_loop.sessions[0].app;
                app.active_chat = app.agent_chat_index[&child];
                app.lua_event_handle = host.event_handle();
                app.keymap_reader = host.keymap_reader();
                if by == Reactivation::WakingKey {
                    event_loop.handle_input(Event::Key(KeyEvent::new(
                        KeyCode::Char('y'),
                        KeyModifiers::CONTROL,
                    )));
                } else {
                    let typed = match by {
                        Reactivation::WakingCommand => WAKING_COMMAND,
                        _ => INPUT,
                    };
                    event_loop.handle_input(Event::Paste(typed.into()));
                    event_loop.handle_input(Event::Key(KeyEvent::new(
                        KeyCode::Enter,
                        KeyModifiers::NONE,
                    )));
                    assert_eq!(event_loop.sessions[0].app.input_box.buffer.value(), typed);
                }
                if by == Reactivation::InputClearedWhileWaking {
                    event_loop.handle_input(Event::Key(key::QUIT.to_key_event()));
                    assert!(event_loop.sessions[0].app.input_box.is_empty());
                }
                if switched_while_waking {
                    event_loop.sessions[0].app.active_chat = 0;
                    event_loop.handle_input(Event::Paste(ROOT_DRAFT.into()));
                }
                loop {
                    let completion = event_loop.internal_rx.recv_timeout(PUMP_TIMEOUT).unwrap();
                    let woke = if let InternalEvent::AgentWoken { agent, result, .. } = &completion
                    {
                        assert_eq!(*agent, child);
                        result.as_ref().unwrap();
                        true
                    } else {
                        false
                    };
                    event_loop.handle_internal(completion);
                    if woke {
                        break;
                    }
                }
                if switched_while_waking {
                    let app = &mut event_loop.sessions[0].app;
                    assert_eq!(app.selected_agent_id(), Some(root));
                    assert_eq!(app.input_box.buffer.value(), ROOT_DRAFT);
                    app.active_chat = app.agent_chat_index[&child];
                    app.sync_focused_queue();
                }
                let app = &event_loop.sessions[0].app;
                assert!(app.input_box.is_empty(), "{:?}", app.last_notice());
                event_loop.handle_input(Event::Key(key::UNDO.to_key_event()));
                let app = &event_loop.sessions[0].app;
                assert!(app.input_box.is_empty(), "{:?}", app.last_notice());
            } else {
                let outcome = smol::block_on(bounded_session_op(
                    async {
                        Ok(command_runtime
                            .registry
                            .dispatch_input(
                                &event_loop.sessions[0].app.command_target,
                                COMMAND.into(),
                            )
                            .await)
                    },
                    PUMP_TIMEOUT,
                ))
                .unwrap();
                assert!(
                    matches!(
                        outcome,
                        makima_commands::InputDispatch::Dispatched(
                            makima_commands::CommandOutcome::Completed
                        )
                    ),
                    "{outcome:?}"
                );
                assert!(matches!(
                    host.ui_action_rx().recv_timeout(PUMP_TIMEOUT).unwrap(),
                    UiAction::Notice { text, .. } if text == OBSERVED
                ));
            }
            let saved = received.recv_timeout(PUMP_TIMEOUT).unwrap().unwrap();
            let sent = manager.full_history(child, true).unwrap();
            assert_eq!(sent.last().unwrap().user_text(), Some(INPUT));
            let child_config = saved.scopes[&Some(child)].config.as_ref().unwrap();
            assert_eq!(child_config.mode.id, READ_ONLY);
            assert!(child_config.mode.restrict_write_to.is_none());
            assert_eq!(saved.scopes[&Some(root)], before.scopes[&Some(root)]);
            let node = manager.node(child).unwrap();
            assert_eq!(node.graph_lifecycle, GraphLifecycle::Live);
            assert_eq!(node.residency, AgentResidency::Resident);
            let config = manager.actor(child).unwrap().effective_config().unwrap();
            assert!(makima_agent::modes::is_read_only_fallback(&config.mode));
            assert!(
                config
                    .mode_def
                    .as_ref()
                    .unwrap()
                    .restrict_write_to
                    .is_none()
            );
            assert!(Arc::ptr_eq(
                &root_config,
                &event_loop.sessions[0].config().unwrap()
            ));
            assert_eq!(
                event_loop.sessions[0].app.selected_agent_id(),
                Some(match by {
                    Reactivation::LuaSend => root,
                    _ => child,
                })
            );
            manager.close_subtree(child).unwrap();
        },
    );
}

#[test]
fn committed_replacement_restores_outgoing_accepted_theme_preview() {
    const ORIGINAL_THEME: &str = "dracula";
    const PREVIEW_THEME: &str = "tokyonight";

    let _guard = crate::theme::theme_test_guard();
    let harness = RuntimeHarness::new();
    let mut runtime = harness.runtime(harness.session());
    let provider = Arc::clone(&runtime.app.theme_provider);
    provider.select(ORIGINAL_THEME);
    let target = runtime.app.command_target.id();
    let command = runtime
        .app
        .command_runtime
        .registry
        .resolve_for(&runtime.app.command_target, "/theme")
        .unwrap();
    let completion = runtime
        .app
        .command_runtime
        .registry
        .open_completion(command, target)
        .unwrap();
    let makima_commands::CompletionResult::Items(candidates) =
        smol::block_on(completion.complete(Arc::from(""), Arc::from(""), 0, Arc::from("insert")))
    else {
        panic!("expected theme completion items");
    };
    let candidate = candidates
        .iter()
        .find(|candidate| candidate.item().insertion.as_ref() == PREVIEW_THEME)
        .unwrap();
    completion.highlight(candidate).unwrap();
    completion.accept(candidate.clone()).unwrap();
    assert_eq!(provider.current_theme_name(), PREVIEW_THEME);

    let prepared = harness.prepare();
    let old = replace_and_activate(&mut runtime, prepared, &harness.ctx().model_slot).unwrap();

    assert_eq!(provider.current_theme_name(), ORIGINAL_THEME);
    release_runtime(old);
    release_runtime(runtime);
}

#[test]
fn replacement_preserves_exit_on_done() {
    let harness = RuntimeHarness::new();
    let mut runtime = harness.runtime(harness.session());
    runtime.app.exit_on_done = true;
    let cancel = runtime.lifetime_cancel.clone();
    let prepared = harness.prepare();

    let old = replace_and_activate(&mut runtime, prepared, &harness.ctx().model_slot).unwrap();

    assert!(runtime.app.exit_on_done);
    assert!(cancel.is_cancelled());
    assert!(!runtime.lifetime_cancel.is_cancelled());
    release_runtime(old);
    release_runtime(runtime);
}

#[test]
fn same_id_replacement_rejects_in_flight_lease() {
    const OUTGOING_DRAFT: &str = "draft before replacement";
    const RESTORED_DRAFT: &str = "replacement restored prompt";

    let harness = RuntimeHarness::new();
    let mut session = harness.session();
    let id = session.id;
    let mut runtime = harness.runtime(session.clone());
    runtime.app.input_box.set_input(OUTGOING_DRAFT.into());
    session.meta.input_draft = Some(RESTORED_DRAFT.into());
    let generation = runtime.generation;
    let target = runtime.app.command_target.id();
    let (manager, root) = runtime.handles.manager_and_root();
    let provider = harness.ctx().model_slot.load().provider.identity();
    let target_count = harness.target_count();
    let (internal_tx, internal_rx) = flume::unbounded();
    let (entered_tx, entered_rx) = flume::bounded(1);
    let (release_tx, release_rx) = flume::bounded(1);
    start_runtime_heartbeat_with(&mut runtime, &internal_tx, move |lease| {
        entered_tx.send(()).unwrap();
        release_rx.recv().unwrap();
        (lease, Ok(session_lock::LockBeat::Held))
    });
    entered_rx.recv().unwrap();

    assert_eq!(
        ensure_replacement_lock_available(&runtime, id),
        Err(LOCK_UNAVAILABLE_REPLACEMENT_ERR)
    );
    assert_eq!(runtime.generation, generation);
    assert_eq!(runtime.app.command_target.id(), target);
    assert_eq!(
        runtime.handles.manager_and_root().0.generation(),
        manager.generation()
    );
    assert_eq!(runtime.handles.manager_and_root().1, root);
    assert_eq!(
        harness.ctx().model_slot.load().provider.identity(),
        provider
    );
    assert_eq!(harness.target_count(), target_count);
    assert_eq!(runtime.app.input_box.buffer.value(), OUTGOING_DRAFT);
    assert!(matches!(
        runtime.session_lock,
        Some(SessionLockState::InFlight(_))
    ));

    release_tx.send(()).unwrap();
    let InternalEvent::SessionHeartbeat(event_generation) = internal_rx.recv().unwrap() else {
        panic!("expected heartbeat completion");
    };
    assert_eq!(event_generation, generation);
    complete_runtime_heartbeat(&mut runtime);
    assert!(matches!(
        runtime.session_lock,
        Some(SessionLockState::Held(_))
    ));
    ensure_replacement_lock_available(&runtime, id).unwrap();

    let prepared = harness
        .ctx()
        .prepare_replacement_runtime(session, None, &runtime)
        .unwrap();
    let old = replace_and_activate(&mut runtime, prepared, &harness.ctx().model_slot).unwrap();
    assert_eq!(runtime.id(), id);
    assert_ne!(runtime.generation, generation);
    assert_eq!(runtime.app.input_box.buffer.value(), RESTORED_DRAFT);
    release_runtime(old);
    release_runtime(runtime);
}
