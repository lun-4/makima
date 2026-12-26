use super::*;
use crate::BUNDLE;
use crate::components::keybindings::key;
use crate::repaint::Cadence;
use makima_agent::journal::Draft;
use makima_agent::memory::LONG_SESSION_BYTES;
use makima_agent::plan_state::content_sha256;
use makima_agent::{BufferSnapshot, SubmitWhen};
use makima_lua::test_support::PluginHostTestExt;
use makima_providers::{ImageMediaType, ImageSource};
use std::sync::atomic::AtomicBool;
use test_case::test_case;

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

/// The first frame comes long before the end of a restore, and memory that the
/// worker gives back before the end would only fill up again.
#[test_case(true; "lua_still_draws")]
#[test_case(false; "ended")]
fn load_memory_is_released_once_when_the_restore_ended(still_draws: bool) {
    const MESSAGES: usize = 8;
    let restoring = Arc::new(AtomicBool::new(true));
    with_event_loop_runtime(
        |harness| {
            let mut session = harness.session();
            for _ in 0..MESSAGES {
                session.push_message(Message::user("x".repeat(LONG_SESSION_BYTES / MESSAGES)));
            }
            session.save(&harness.ctx().storage).unwrap();
            let mut runtime = harness.runtime(session);
            // In place of the flag that Lua clears at a time of its own.
            runtime.app.restoring = Arc::clone(&restoring);
            runtime
        },
        |event_loop| {
            event_loop.sessions[0].poll_restoring();
            event_loop.publish_views();
            restoring.store(still_draws, Ordering::Relaxed);
            event_loop.sessions[0].poll_restoring();
            event_loop.publish_views();
            let client = &event_loop.sessions[0].handles.events;
            assert_eq!(client.release_load_memory(), still_draws);
            assert!(!client.release_load_memory());
            let session = Arc::clone(&event_loop.sessions[0].handles.live.session);
            let synced = event_loop.sessions[0].app.lua_event_handle.sync();
            synced.unwrap().recv_timeout(HANG_GUARD).unwrap();
            assert_eq!(session.release_load_memory(), still_draws);
            assert!(!session.release_load_memory());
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
    restarted.change_host(|ctx| ctx.workspace_cwd = durable.cwd.clone());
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
    let host = harness.ctx().host();
    let mut session = host.rooted_for_test(harness.session());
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
    host.append_for_test(&session);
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
        let ticket = reserve_config_change(&target, None, &runtime.coordinator, None).unwrap();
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
            harness.ctx().spawn_runtime(session, None).unwrap()
        },
        |event_loop| {
            let (_input_tx, input_rx) = flume::unbounded();
            event_loop.input = InputReader::from_receiver(input_rx);
            let runtime = &mut event_loop.sessions[0];
            assert!(runtime.handles.queue.is_empty());
            assert!(!runtime.app.is_shown());
            let header = BufferSnapshot::plain_text(HEADER.into());
            runtime
                .app
                .body_sink
                .as_ref()
                .unwrap()
                .send_for_test(AgentEvent::ToolHeaderSnapshot {
                    call: TOOL_ID.into(),
                    snapshot: header.clone(),
                    theme_gen: None,
                    agent: None,
                });
            runtime.activate_deferred();
            runtime.activate_deferred();

            assert!(runtime.handles.queue.is_empty());
            assert_eq!(runtime.app.input_box.buffer.value(), DRAFT);
            let (manager, root_id) = runtime.handles.manager_and_root();
            assert!(manager.actor(root_id).unwrap().latest_ticket().is_none());
            assert!(runtime.app.is_shown());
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

/// Nothing was typed, only an image was pasted. It is there each time the user
/// comes back, also when nothing is done with it.
#[test]
fn a_draft_of_nothing_but_an_image_comes_back_every_time() {
    let harness = RuntimeHarness::new();
    let mut runtime = harness
        .ctx()
        .spawn_runtime(harness.session_with_message(), None)
        .unwrap();
    runtime.activate_deferred();
    let image = ImageSource::new(ImageMediaType::Png, "aW1n".into());
    runtime.app.input_box.attach_image(image);
    let id = runtime.id();
    for visit in 0..3 {
        assert!(runtime.app.leave_input().is_empty());
        runtime.app.refresh_session_projection();
        assert!(runtime.app.state.projection.has_drafts(), "visit {visit}");
        smol::block_on(runtime.handles.manager_and_root().0.journal().flush()).unwrap();
        let stored = AppSession::load(id, &harness.ctx().storage).unwrap();
        assert_eq!(stored.meta.draft_images.len(), 1, "visit {visit}");
        release_runtime(runtime);
        runtime = harness.ctx().spawn_runtime(stored, None).unwrap();
        assert!(!runtime.app.is_shown(), "visit {visit}");
        runtime.activate_deferred();
        assert_eq!(runtime.app.input_box.pending_images().len(), 1);
        // Typing does not cost the image, whatever becomes of this process.
        runtime.app.input_box.set_input(format!("visit {visit}"));
        runtime.app.persist_input();
        runtime.app.input_box.set_input(String::new());
        runtime.app.persist_input();
    }
    runtime.app.input_box.take_pending_images();
    runtime.app.persist_input();
    runtime.app.refresh_session_projection();
    assert!(
        !runtime.app.state.projection.has_drafts(),
        "the user took it back"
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
    let mut runtime = harness.ctx().spawn_runtime(session, None).unwrap();

    assert!(!runtime.app.is_shown());
    runtime.activate_deferred();
    assert_eq!(runtime.app.input_box.buffer.value(), DRAFT);

    let draft = runtime.app.state.projection.draft(None);
    assert_eq!(draft.map(Draft::text), Some(DRAFT));
    smol::block_on(runtime.handles.manager_and_root().0.journal().flush()).unwrap();
    let stored = AppSession::load(runtime.id(), &harness.ctx().storage).unwrap();
    assert_eq!(stored.meta.input_draft.as_deref(), Some(DRAFT));

    release_runtime(runtime);
}

#[test_case(false ; "same_session")]
#[test_case(true ; "reset")]
fn replacement_preserves_unsaved_input_history(reset: bool) {
    const PROMPT: &str = "not saved to disk";

    let harness = RuntimeHarness::new();
    let mut runtime = harness.runtime(harness.session());
    runtime.app.input_box.set_input(PROMPT.into());
    assert_eq!(runtime.app.input_box.submit().unwrap().text, PROMPT);

    if reset {
        let next = harness.runtime(harness.session());
        release_runtime(install_runtime(&mut runtime, next));
    } else {
        let seed = current_seed(&runtime);
        reopen(harness.ctx(), &mut runtime, seed);
    }
    runtime.app.input_box.history_up();

    assert_eq!(runtime.app.input_box.buffer.value(), PROMPT);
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
            let host = harness.ctx().host();
            let mut session = host.rooted_for_test(harness.session());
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
            host.append_for_test(&session);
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
                .install_orchestration_services(event_loop.ctx.orchestration.clone());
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
                let port = port_on(&event_loop.ctx, host.event_handle());
                let app = &mut event_loop.sessions[0].app;
                app.active_chat = app.agent_chat_index[&child];
                app.lua_event_handle = port;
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
                                event_loop.sessions[0].commands.target_for_test(),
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
    let app = &mut runtime.app;
    app.update(Msg::Paste(format!("/theme {PREVIEW_THEME}")));
    while app.command_palette.cadence() == Cadence::PENDING {
        let _ = app.tick();
        std::thread::yield_now();
    }
    app.update(Msg::Key(crate::components::key(KeyCode::Tab)));
    assert!(app.command_palette.has_accepted_argument());
    assert_eq!(provider.current_theme_name(), PREVIEW_THEME);

    let next = harness.runtime(harness.session());
    let old = install_runtime(&mut runtime, next);

    assert_eq!(provider.current_theme_name(), ORIGINAL_THEME);
    release_runtime(old);
    release_runtime(runtime);
}

#[test]
fn replacement_preserves_exit_on_done() {
    let harness = RuntimeHarness::new();
    let mut runtime = harness.runtime(harness.session());
    runtime.app.exit_on_done = true;
    let next = harness.runtime(harness.session());
    let old = install_runtime(&mut runtime, next);

    assert!(runtime.app.exit_on_done);
    release_runtime(old);
    release_runtime(runtime);
}
