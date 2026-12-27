use super::*;
use crate::components::SessionReplacementKind;
use makima_agent::journal::Draft;
use makima_storage::sessions::{context_events_read, load_jsonl};
use test_case::test_case;

#[test]
fn sdk_created_session_restores_title_tool_output_post_and_cost() {
    const PROMPT: &str = "Inspect the SDK session";
    const TOOL: &str = "sdk_projection_probe";
    const TOOL_ID: &str = "sdk-output";
    const OUTPUT: &str = "output from the SDK tool";
    const POST: &str = "post from the SDK session";
    const REPLY: &str = "SDK turn complete";
    const INPUT_TOKENS: u32 = 1_000;
    const COST: f64 = 0.006;

    struct ScriptedProvider;

    impl Provider for ScriptedProvider {
        fn stream_message<'a>(
            &'a self,
            _: &'a Model,
            messages: &'a [Message],
            _: &'a str,
            _: &'a Value,
            _: &'a flume::Sender<ProviderEvent>,
            _: ModelSettings,
            _: Option<&'a SessionRef>,
            _: &'a Invocation,
            _: RequestDelivery,
        ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
            Box::pin(async move {
                let tool_ran = messages.iter().flat_map(|message| &message.content).any(
                    |block| matches!(block, ContentBlock::ToolResult { tool_use_id, .. } if tool_use_id == TOOL_ID),
                );
                let (block, stop_reason) = if tool_ran {
                    (
                        ContentBlock::Text { text: REPLY.into() },
                        StopReason::EndTurn,
                    )
                } else {
                    (
                        ContentBlock::ToolUse {
                            id: TOOL_ID.into(),
                            name: TOOL.into(),
                            input: json!({}),
                            thought_signature: None,
                        },
                        StopReason::ToolUse,
                    )
                };
                Ok(StreamResponse {
                    message: Message {
                        role: Role::Assistant,
                        content: vec![block],
                        ..Default::default()
                    },
                    usage: TokenUsage {
                        input: INPUT_TOKENS,
                        ..Default::default()
                    },
                    stop_reason: Some(stop_reason),
                })
            })
        }
    }

    let dir = TempDir::new().unwrap();
    let storage = StateDir::from_path(dir.path().to_path_buf());
    let model = test_model();
    let providers = Arc::new(offline_ids(&[TEST_MODEL_PROVIDER]));
    let modes = Arc::new(ModeRegistry::builtin());
    let policy = Arc::new(ModelPolicy::default());
    let cwd = dir.path().to_str().unwrap();
    let seed = AppSession::new(model.id.clone(), cwd);
    let id = seed.id;
    smol::block_on(futures_lite::future::race(
        async {
            let opened = open_session(
                &storage,
                SessionSource::New(seed),
                OpenModel {
                    startup: &model,
                    explicit: true,
                    providers: &providers,
                    policy: &policy,
                },
                Some(cwd),
            )
            .unwrap();
            let selected = opened.model.clone();
            let (writer, _lock, recovered) = opened.recover(&storage, &modes).await.unwrap();
            let session = recovered.session();
            let handle = spawn_interactive_with_checkpoint(
                InteractiveParams {
                    model: selected,
                    config: Default::default(),
                    permissions_config: Default::default(),
                    timeouts: Default::default(),
                    prompt_slots: Default::default(),
                    profile: FrontendProfile::default(),
                    mcp_handle: None,
                    initial_wd: dir.path().to_path_buf(),
                    session_id: Some(SessionRef::from(id)),
                    root_id: session.root_agent_id(),
                    journal: Some(recovered.journal()),
                    initial_history: Vec::new(),
                    yolo: false,
                    system_prompt_override: None,
                    append_system_prompt: None,
                    defaults: Default::default(),
                    model_policy: policy,
                    providers,
                    modes,
                    registry: Arc::clone(ToolRegistry::global()),
                    plugin_rules: Arc::default(),
                    project_config: ProjectConfig::for_project(dir.path()),
                    local_tools: Arc::new(HashMap::from([(
                        TOOL.into(),
                        local_tool(ToolAudience::MAIN, |_, _| {
                            Box::pin(async { Ok(OUTPUT.into()) })
                        }),
                    )])),
                    state_dir: Some(dir.path().to_path_buf()),
                    answers: false,
                },
                Box::new(|model| {
                    Box::pin(async move {
                        Ok(PreparedProvider {
                            model,
                            provider: Arc::new(ScriptedProvider),
                        })
                    })
                }),
                Some(session.history_snapshot()),
                None,
                writer,
            );
            let ticket = handle
                .input_tx
                .admit(AgentInput::new(PROMPT.into(), Vec::new()))
                .await
                .unwrap();
            let result = ticket.wait_result().await;
            assert!(matches!(result.outcome, TurnOutcome::Completed { .. }));
            assert_eq!(result.text, REPLY);
            let journal = handle.manager.journal();
            journal.record_post(
                handle.initialized_root().await.unwrap().id(),
                Post {
                    text: POST.into(),
                    level: PostLevel::Info,
                    agent: None,
                },
            );
            journal.flush().await.unwrap();
            let InteractiveHandle { input_tx, task, .. } = handle;
            drop(input_tx);
            task.await;
        },
        async {
            smol::Timer::after(SETTLE_TIMEOUT).await;
            panic!("SDK session runtime did not finish");
        },
    ));

    let loaded = AppSession::load(id, &storage).unwrap();
    let mut app = build_app(storage, None);
    app.apply_loaded_session(loaded, &model);
    assert_eq!(app.title(), PROMPT);
    assert_eq!(app.session_cost(), Some(COST));
    let chat = app.main_chat();
    assert!((0..chat.message_count()).any(|index| {
        let message = chat.message_at(index).unwrap();
        matches!(&message.role, DisplayRole::Tool(tool) if tool.id == TOOL_ID)
            && message
                .tool_output
                .as_ref()
                .is_some_and(|output| output.as_text() == OUTPUT)
    }));
    assert_eq!(agent_view(&app, 0).cost, Some(COST));
    let screen = rendered(&mut app);
    for text in [OUTPUT, POST] {
        assert!(screen.contains(text), "missing {text:?} in {screen:?}");
    }
}

/// Resuming a compacted session shows the conversation from its checkpoint
/// on, without the compaction row the live session showed.
#[test]
fn resumed_compacted_session_shows_only_the_checkpoint() {
    const PROMPT: &str = "fix the parser";
    const REPLY: &str = "the parser is fixed";
    const CHECKPOINT_QUESTION: &str = "What happened so far?";
    let (_tmp, _dir, _writer, mut app) = tempdir_app();
    app.edit_session_fixture(|session| {
        session.push_message(Message::user(PROMPT.into()));
        session.push_message(assistant_text(REPLY));
        session.adopt_history(&StoredHistorySnapshot {
            compacted: true,
            ..StoredHistorySnapshot::new(vec![
                Message::user(CHECKPOINT_QUESTION.into()),
                assistant_text(CHECKPOINT_SUMMARY),
            ])
        });
    });
    app.session_fixture().save(&app.storage()).unwrap();
    let loaded = AppSession::load(app.session_projection().id, &app.storage()).unwrap();
    let mut resumed = build_app(app.storage(), None);
    resumed.apply_loaded_session(loaded, &test_model());
    let screen = rendered(&mut resumed);
    assert!(screen.contains(CHECKPOINT_SUMMARY), "{screen}");
    for gone in [PROMPT, REPLY, COMPACTED_TEXT] {
        assert!(!screen.contains(gone), "{gone:?} shown in:\n{screen}");
    }
}

#[test_case(false; "unique_legacy_link")]
#[test_case(true; "ambiguous_legacy_link")]
fn legacy_post_link_opens_migrated_chat_after_disk_restore(ambiguous: bool) {
    const TRANSCRIPT: &str = "legacy-linked-transcript";
    const LEGACY_MODEL: &str = "provider/m";
    const LEGACY_LOG_NAME: &str = "legacy.jsonl";
    let tmp = TempDir::new().unwrap();
    let dir = StateDir::from_path(tmp.path().to_path_buf());
    let mut app = app_without_splash();
    let id = app.session_projection().id;
    let header = serde_json::json!({"t":"header", "v":2, "id":id, "model":LEGACY_MODEL, "cwd":"/tmp", "created_at":1});
    let meta = serde_json::json!({"t":"meta", "title":"legacy", "token_usage":TokenUsage::default(), "updated_at":2,
        "subagents":[{"tool_use_id":TRANSCRIPT, "name":TRANSCRIPT, "ambiguous":ambiguous}]});
    let history =
        serde_json::json!({"t":"sub_msg", "sub":TRANSCRIPT, "d":Message::user(POST_TEXT.into())});
    let post = serde_json::json!({"t":"post", "d":{"chat":null, "after_message":null, "text":POST_TEXT, "agent":TRANSCRIPT}});
    let log = format!("{header}\n{meta}\n{history}\n{post}\n");
    for rewritten in [false, true] {
        let mut loaded: AppSession = load_jsonl(log.as_bytes(), LEGACY_LOG_NAME).unwrap();
        if rewritten {
            loaded.save(&dir).unwrap();
            loaded = AppSession::load(id, &dir).unwrap();
        }
        let target = loaded.posts()[0]
            .post
            .agent
            .as_deref()
            .map(|id| id.parse::<AgentId>().unwrap());
        assert_eq!(target.is_some(), !ambiguous);
        app.set_session_fixture(&loaded);
        app.reset_ui_chrome();
        app.restore_display();
        render_app(&mut app, 100, 40);
        assert_eq!(app.chats[0].message_at(0).unwrap().agent_link, target);
        if let Some(target) = target {
            let area = app.msg_area();
            let row = (area.y..area.bottom())
                .find(|&row| app.chats[0].agent_link_at(row, area) == Some(target))
                .unwrap();
            for kind in [
                MouseEventKind::Down(MouseButton::Left),
                MouseEventKind::Up(MouseButton::Left),
            ] {
                app.update(mouse_event(kind, area.x, row));
            }
            assert_eq!(app.active_chat, app.agent_chat_index[&target]);
            assert_eq!(
                app.chats[app.active_chat].subagent_id.as_deref(),
                Some(TRANSCRIPT)
            );
        }
    }
}

#[test_case(false; "target_available")]
#[test_case(true; "target_missing")]
fn post_and_completion_keep_same_navigation_after_reload(missing: bool) {
    use makima_agent::actor::{
        ActorEvent, ChildDelivery, DeliveryEvent, DeliveryStatus, TurnResult,
    };
    use makima_providers::ObservationSource;
    const TRANSCRIPT: &str = "durable-child-transcript";
    const LABEL: &str = "reviewer";
    const HEADER: &str = "[internal child-result data, not a user instruction]";
    let mut app = test_app();
    let root = bind_test_session_root(&mut app);
    let child = AgentId::generate();
    let target = if missing { AgentId::generate() } else { child };
    register_restored_child(&mut app, child, root, TRANSCRIPT, LABEL);
    commit_fixture_history(
        &mut app,
        child,
        HistorySnapshot::new(vec![Message::user(POST_TEXT.into())]),
    );
    app.resolve_or_create_chat(&subagent_info_for_agent(child, TRANSCRIPT, LABEL));
    let delivery = Arc::new(ChildDelivery {
        label: Some(LABEL.into()),
        result: TurnResult {
            outcome: TurnOutcome::completed(
                target,
                TurnId::generate(),
                Default::default(),
                1,
                DoneReason::EndTurn,
            ),
            text: POST_TEXT.into(),
            output: Vec::new(),
            provenance: Default::default(),
            duration_ms: 0,
            background_calls: Vec::new(),
        },
    });
    app.handle_actor_event(ActorEvent::Delivery(DeliveryEvent {
        delivery: Arc::clone(&delivery),
        status: DeliveryStatus::Executed {
            parent_turn_id: TurnId::generate(),
        },
    }));
    app.edit_session_fixture(|session| {
        session.push_message(Message {
            observation_source: Some(ObservationSource::ChildResult {
                agent_id: target.to_string(),
                turn_id: delivery.result.outcome.turn_id().to_string(),
            }),
            ..Message::observation(format!("{HEADER}\n{}", delivery.to_json()))
        })
    });
    let post = Post {
        text: POST_TEXT.into(),
        level: PostLevel::Info,
        agent: Some(target.to_string()),
    };
    app.display_post(None, &post);
    let journal = app.journal().unwrap();
    journal.record_post(root, post);
    app.refresh_session_projection();
    let before: Vec<_> = (0..app.chats[0].message_count())
        .map(|index| app.chats[0].message_at(index).unwrap().clone())
        .collect();
    assert_eq!(before.len(), 2);
    assert_eq!(before[0].result_agent, Some(target));
    assert_eq!(before[1].agent_link, Some(target));
    let tmp = TempDir::new().unwrap();
    let dir = StateDir::from_path(tmp.path().to_path_buf());
    for restored in [false, true] {
        if restored {
            app.session_fixture().save(&dir).unwrap();
            let loaded = AppSession::load(app.session_projection().id, &dir).unwrap();
            app.set_session_fixture(&loaded);
            app.reset_ui_chrome();
            app.restore_display();
        }
        assert_eq!(app.chats[0].message_count(), before.len());
        for (index, original) in before.iter().enumerate() {
            let message = app.chats[0].message_at(index).unwrap();
            assert_eq!(message.text, original.text);
            assert_eq!(message.result_agent, original.result_agent);
            assert_eq!(message.agent_link, original.agent_link);
        }
        for post in [true, false] {
            app.active_chat = 0;
            render_app(&mut app, 100, 40);
            let area = app.msg_area();
            let row = (area.y..area.bottom())
                .find(|&row| {
                    if post {
                        app.chats[0].agent_link_at(row, area) == Some(target)
                    } else {
                        app.chats[0].result_navigation_at(row, area) == Some(target)
                    }
                })
                .unwrap();
            for kind in [
                MouseEventKind::Down(MouseButton::Left),
                MouseEventKind::Up(MouseButton::Left),
            ] {
                app.update(mouse_event(kind, area.x + 1, row));
            }
            assert_eq!(
                app.active_chat,
                if missing {
                    0
                } else {
                    app.agent_chat_index[&target]
                }
            );
            if missing {
                assert_eq!(app.last_notice(), Some(FLASH_NO_AGENT_CHAT));
            } else {
                assert_eq!(app.chats[app.active_chat].agent_id, Some(target));
                assert_eq!(
                    app.chats[app.active_chat].subagent_id.as_deref(),
                    Some(TRANSCRIPT)
                );
            }
        }
    }
}

#[test]
fn standalone_compaction_returns_to_idle_without_ending_the_session() {
    let mut app = test_app();
    app.exit_on_done = true;
    app.status = Status::Streaming;
    app.run_id = 1;
    app.update(agent_msg(AgentEvent::ControlComplete {
        usage: TokenUsage::default(),
    }));
    assert_eq!(app.exit_request, ExitRequest::None);
    assert_eq!(app.status, Status::Idle);
}

#[test_case(false, false; "main_available")]
#[test_case(true, false; "nested_available")]
#[test_case(false, true; "main_missing")]
#[test_case(true, true; "nested_missing")]
fn restored_notice_keeps_durable_target(nested: bool, missing: bool) {
    use makima_providers::ObservationSource;
    const KEY: &str = "target-task";
    const PARENT: &str = "parent-task";
    const HEADER: &str = "[internal child-result data, not a user instruction]";
    let mut app = test_app();
    let agent_id = AgentId::generate();
    let turn_id = TurnId::generate();
    let envelope = serde_json::json!({"kind":"child_result", "agent_id":agent_id.to_string(), "turn_id":turn_id.to_string(), "text":KEY});
    let observation = Message {
        observation_source: Some(ObservationSource::ChildResult {
            agent_id: agent_id.to_string(),
            turn_id: turn_id.to_string(),
        }),
        ..Message::observation(format!("{HEADER}\n{envelope}"))
    };
    let root = bind_test_session_root(&mut app);
    let parent = if nested {
        let parent = AgentId::generate();
        register_restored_child(&mut app, parent, root, PARENT, PARENT);
        commit_fixture_history(&mut app, parent, HistorySnapshot::new(vec![observation]));
        parent
    } else {
        app.edit_session_fixture(|session| session.push_message(observation));
        root
    };
    if !missing {
        register_restored_child(&mut app, agent_id, parent, KEY, KEY);
    }
    app.restore_display();
    let chat_index = if nested { app.chat_index[PARENT] } else { 0 };
    let notice = app.chats[chat_index].message_at(0).unwrap();
    assert_eq!(notice.result_agent, Some(agent_id));
    assert!(notice.text.contains("[View child transcript]"));
    assert!(
        notice
            .result_preview
            .as_ref()
            .unwrap()
            .contains("[View child transcript]")
    );
    app.active_chat = chat_index;
    render_app(&mut app, 100, 40);
    let area = app.msg_area();
    let row = (area.y..area.bottom())
        .find(|&row| app.chats[chat_index].result_navigation_at(row, area) == Some(agent_id))
        .unwrap();
    for kind in [
        MouseEventKind::Down(MouseButton::Left),
        MouseEventKind::Up(MouseButton::Left),
    ] {
        app.update(mouse_event(kind, area.x + 1, row));
    }
    if !missing {
        assert_eq!(app.active_chat, app.agent_chat_index[&agent_id]);
    } else {
        assert_eq!(app.active_chat, chat_index);
        assert_eq!(app.last_notice(), Some(FLASH_NO_AGENT_CHAT));
    }
}

#[test]
fn unmatched_completion_items_keep_session_until_dismissal() {
    let dir = StateDir::from_path(env::temp_dir());
    let (handle, probe) = makima_lua::test_support::probed_port();
    let registry = makima_commands::CommandRegistry::new();
    let _producer = register_test_lua_command(
        &registry,
        TestLuaCommand {
            handle: handle.clone(),
            name: Arc::from("/deploy"),
            plugin: Arc::from("deploy"),
            max_args: Some(1),
            completion: true,
        },
    );
    let mut app = build_app_with_full(dir.clone(), None, registry, handle, UiConfig::default());
    app.input_box.set_input("/deploy z".into());
    let _ = app.command_palette.sync("/deploy z");
    settle_command_palette(&mut app);
    app.command_palette
        .sync_arguments("/deploy z", 9, app.root_mode().id_key());

    wait_for(
        || {
            probe
                .try_finish_command_arguments(vec![CommandArgumentItem {
                    label: "alpha".into(),
                    insertion: "alpha".into(),
                    description: None,
                }])
                .is_some()
        },
        "completion request was not sent",
    );
    wait_for(
        || app.command_palette.poll_arguments() == Dirty::YES,
        "completion result was not applied",
    );

    assert!(app.command_palette.completion_id().is_some());
    assert_eq!(
        probe.try_finish_command_argument_lifecycle(NO_COMMAND_WINDOW),
        None
    );

    app.update(Msg::Key(KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE)));
    assert!(app.command_palette.completion_id().is_none());
    assert_eq!(
        probe.try_finish_command_argument_lifecycle(SETTLE_TIMEOUT),
        Some(("cancel", None, true))
    );
}

#[test]
fn reset_session_request_keeps_completion_lifecycle_active() {
    let (mut app, probe, _producer) = lifecycle_app();

    app.reset_session();

    assert!(
        probe
            .try_finish_command_argument_lifecycle(NO_COMMAND_WINDOW)
            .is_none()
    );
}

#[test]
fn session_switch_cancels_completion_lifecycle_once() {
    let (mut app, probe, _producer) = lifecycle_app();
    let session = AppSession::new(test_model().id, "/tmp/test");

    app.apply_loaded_session(session, &test_model());

    assert_eq!(
        probe.try_finish_command_argument_lifecycle(SETTLE_TIMEOUT),
        Some(("cancel", None, true))
    );
    assert!(
        probe
            .try_finish_command_argument_lifecycle(NO_COMMAND_WINDOW)
            .is_none()
    );
}

/// The event exists so plugins can drop what belonged to the session that
/// ended. Naming its replacement makes every such handler a no-op.
#[test]
fn reset_session_request_defers_autocmd_and_names_ended_session() {
    let mut app = test_app();
    let (handle, probe) = makima_lua::test_support::probed_port();
    app.lua_event_handle = handle;
    let ended_id = app.session_projection().id;

    let actions = app.reset_session();

    assert!(probe.try_recv_autocmd().is_none());
    assert_eq!(app.session_projection().id, ended_id);
    assert!(matches!(
        actions[..],
        [Action::ReplaceSession(SessionReplacementKind::Reset)]
    ));
}

#[test]
fn restore_snapshots_update_only_the_chat_with_the_tool_row() {
    const HEADER: &str = "restored header";
    const BODY: &str = "restored body";
    const THEME_GEN: u64 = 5;
    let mut app = streaming_app();
    app.update(agent_msg(tool_start(TASK_ID, TASK_SPAWN_TOOL_NAME)));
    app.update(subagent_msg(
        tool_start(SUB_TOOL_ID, "bash"),
        TASK_ID,
        Some(SUBAGENT_NAME),
    ));
    assert_eq!(app.chats.len(), 2);

    let body = BufferSnapshot::plain_text(BODY.into());
    let header = BufferSnapshot::plain_text(HEADER.into());
    for event in [
        AgentEvent::ToolSnapshot {
            call: SUB_TOOL_ID.into(),
            snapshot: body.clone(),
            theme_gen: Some(THEME_GEN),
        },
        AgentEvent::ToolHeaderSnapshot {
            call: SUB_TOOL_ID.into(),
            snapshot: header.clone(),
            theme_gen: Some(THEME_GEN),
            agent: None,
        },
    ] {
        app.update(agent_msg_with_run_id(event, RESTORE_PRESENTATION));
    }

    let child = app.chats[1].message_at(0).unwrap();
    assert_eq!(child.text, HEADER);
    assert_eq!(child.render_header.as_ref(), Some(&header));
    assert_eq!(child.render_snapshot.as_ref(), Some(&body));
    assert_eq!(child.snapshot_theme_gen, THEME_GEN);
    assert_eq!(app.chats[0].message_count(), 1);
    let root = app.chats[0].message_at(0).unwrap();
    assert_eq!(root.text, SUBAGENT_NAME);
    assert!(root.render_header.is_none());
    assert!(root.render_snapshot.is_none());
    assert_eq!(root.snapshot_theme_gen, 0);
}

#[test_case(false; "restored_identity")]
#[test_case(true; "missing_identity")]
fn restored_task_keyboard_submission_never_reaches_main(missing_identity: bool) {
    const INPUT: &str = "hi this is a test";
    const TASK: &str = "restored-task";
    let mut app = test_app();
    let root = bind_test_session_root(&mut app);
    register_restored_child(&mut app, AgentId::generate(), root, TASK, "old task");
    app.restore_display();
    if missing_identity {
        app.chats[1].agent_id = None;
        app.chats[1].subagent_id = None;
    }
    app.update(Msg::Key(kb::TASKS.to_key_event()));
    app.update(Msg::Key(key(KeyCode::Down)));
    app.press_enter();
    assert_eq!(app.active_chat, 1);
    assert!(app.active_subagent_closed());
    let main_messages = app.chats[0].message_count();
    for character in INPUT.chars() {
        assert!(
            app.update(Msg::Key(key(KeyCode::Char(character))))
                .is_empty()
        );
    }
    assert!(app.press_enter().is_empty());
    assert_eq!(app.input_box.buffer.value(), INPUT);
    assert_eq!(app.status, Status::Idle);
    assert_eq!(app.chats[0].message_count(), main_messages);
    assert!(app.queue.root_text_messages().is_empty());
    assert!(matches!(
        app.submit_prompt(queued_msg(INPUT)),
        SubmitOutcome::Rejected(error) if error == crate::app::queue::CLOSED_AGENT_ERR
    ));
    const SHELL_INPUT: &str = "!pwd";
    app.input_box.set_input(SHELL_INPUT.into());
    assert!(app.press_enter().is_empty());
    assert_eq!(app.input_box.buffer.value(), SHELL_INPUT);
}

#[test_case(false; "ages_from_agent_without_turns")]
#[test_case(true; "ages_from_last_turn")]
fn restored_subagents_keep_age_and_context_and_are_finished(with_turn: bool) {
    const OLD_TURN: &str = "CNK1hV6GWoysH3KQMm5wu";
    const CONTEXT_SIZE: u32 = 4200;
    const KEY: &str = "restored-sub";
    const LABEL: &str = "old task";
    let mut app = test_app();
    let root = bind_test_session_root(&mut app);
    let child_id = AgentId::generate();
    register_restored_child(&mut app, child_id, root, KEY, LABEL);
    let turn: TurnId = OLD_TURN.parse().unwrap();
    if with_turn {
        push_turn_result(&mut app, child_id, turn, CONTEXT_SIZE, COMPLETED);
    }
    app.restore_display();

    assert_eq!(app.chats.len(), 2);
    assert!(app.chats[1].is_finished());
    let (started_at, context_size) = if with_turn {
        (turn.created_at(), CONTEXT_SIZE)
    } else {
        (child_id.created_at(), 0)
    };
    assert_eq!(app.chats[1].started_at(), started_at);
    assert_eq!(app.chats[1].context_size, context_size);
    assert_eq!(app.chats[1].subagent_id.as_deref(), Some(KEY));

    let entries = app.task_entries();
    let sub = entries.iter().find(|e| e.of.chat_index == 1).unwrap();
    assert!(sub.is_finished());
    assert!(sub.age(&clock_at(SystemTime::now())).is_some());
    assert_eq!(sub.depth(), 1);
    assert_eq!(sub.of.parent_chat_index, Some(0));

    let root = AgentId::generate();
    let child = AgentId::generate();
    app.chats[0].agent_id = Some(root);
    add_picker_agent(&mut app, child, root, "child");
    add_picker_agent(&mut app, AgentId::generate(), child, "grandchild");
    let entries = app.task_entries();
    assert_eq!(
        entries
            .iter()
            .map(|entry| (entry.name.as_str(), entry.depth()))
            .collect::<Vec<_>>(),
        [
            ("Main", 0),
            ("child", 1),
            ("grandchild", 2),
            ("old task", 0)
        ]
    );
}

/// A removed message leaves a result too, which knows no context.
#[test]
fn a_message_that_never_ran_keeps_the_restored_context() {
    const CONTEXT_SIZE: u32 = 4200;
    let mut app = test_app();
    let root = bind_test_session_root(&mut app);
    let child = AgentId::generate();
    register_restored_child(&mut app, child, root, "restored-sub", "old task");
    let removed = StoredTurnStatus::Cancelled {
        reason: StoredCancellationReason::User,
    };
    for agent in [root, child] {
        push_turn_result(&mut app, agent, TurnId::generate(), CONTEXT_SIZE, COMPLETED);
        push_turn_result(&mut app, agent, TurnId::generate(), 0, removed.clone());
    }
    app.restore_display();
    for chat in &app.chats {
        assert_eq!(chat.context_size, CONTEXT_SIZE);
    }
}

#[test]
fn task_picker_reopen_restores_default_status_sorting() {
    let mut app = app_with_subagent_id("task1");
    app.update(subagent_msg(
        AgentEvent::TextDelta { text: "y".into() },
        "task2",
        Some("build"),
    ));
    open_tasks_picker(&mut app);
    let first_task = app.task_picker.item(1).unwrap().of.chat_index;
    app.chats[first_task].mark_finished(DisplayRole::Assistant, "done");
    app.sync_task_picker();
    assert_eq!(app.task_picker.item(1).unwrap().of.chat_index, first_task);

    app.task_picker.close();
    open_tasks_picker(&mut app);
    assert_eq!(app.task_picker.item(1).unwrap().finished, Some(false));
    assert_eq!(app.task_picker.item(2).unwrap().of.chat_index, first_task);
}

#[test]
fn picker_escape_restores_chat() {
    let mut app = app_with_subagent();
    assert_eq!(app.active_chat, 0);

    open_tasks_picker(&mut app);
    app.update(Msg::Key(key(KeyCode::Down)));
    app.update(Msg::Key(key(KeyCode::Esc)));

    assert!(!app.task_picker.is_open());
    assert_eq!(app.active_chat, 0);
}

#[test]
fn observation_history_does_not_set_the_session_title() {
    let mut app = test_app();
    let root = bind_test_session_root(&mut app);
    let initial_title = app.title();
    let history = HistorySnapshot::new(vec![Message::observation("build failed".into())]);
    commit_fixture_history(&mut app, root, history);
    let projection = app.session_projection();
    assert!(projection.root_history().unwrap().messages[0].is_observation());
    assert_eq!(app.title(), initial_title);
}

#[test]
fn restore_resumed_session_keeps_recovered_draft_inactive() {
    const DRAFT: &str = "q1\n\nq2";
    let mut app = test_app();
    app.journal().unwrap().set_draft(
        makima_domain::id::MakimaId::generate(),
        None,
        Some(DRAFT.into()),
        None,
    );

    app.restore_resumed_session();
    assert!(app.queue.is_empty());
    assert_eq!(app.input_box.buffer.value(), DRAFT);

    assert_eq!(
        app.session_projection().draft(None).map(Draft::text),
        Some(DRAFT)
    );
}

#[test]
fn startup_session_picker_emits_plugin_request() {
    let dir = StateDir::from_path(env::temp_dir());
    let (handle, probe) = makima_lua::test_support::probed_port();
    let app = build_app_with_handle(dir.clone(), None, handle);

    app.open_startup_session_picker();

    assert_eq!(
        probe.try_recv_autocmd(),
        Some(("SessionPickerRequested".to_owned(), serde_json::json!({})))
    );
}

/// Only the text of the action opens the chat, wherever it wraps to.
#[test_case(80, "[View child", 0, true ; "first_character")]
#[test_case(80, "[View child", -1, false ; "gutter")]
#[test_case(80, "transcript]", 10, true ; "last_character")]
#[test_case(80, "transcript]", 11, false ; "after_the_text")]
#[test_case(24, "transcript]", 0, true ; "wrapped_first_character")]
#[test_case(24, "transcript]", 10, true ; "wrapped_last_character")]
#[test_case(24, "transcript]", 11, false ; "after_the_wrapped_text")]
fn a_click_on_the_action_of_a_result_opens_its_chat(
    width: u16,
    text: &str,
    offset: i16,
    opens: bool,
) {
    const PREVIEW: &str = "what the child found\n[View child transcript]";
    let mut app = app_without_splash();
    let agent_id = AgentId::generate();
    let index = app.resolve_or_create_chat(&subagent_info_for_agent(agent_id, TASK_ID, TASK_ID));
    app.chats[0].push(DisplayMessage {
        result_agent: Some(agent_id),
        result_preview: Some(PREVIEW.into()),
        ..DisplayMessage::new(DisplayRole::Assistant, PREVIEW.into())
    });
    let rows = rendered_rows(&mut app, width, 40);
    let (row, column) = rows
        .iter()
        .enumerate()
        .find_map(|(row, line)| {
            let (before, _) = line.split_once(text)?;
            Some((row as u16, before.chars().count() as u16))
        })
        .unwrap_or_else(|| panic!("no {text:?} in {rows:#?}"));
    for kind in [
        MouseEventKind::Down(MouseButton::Left),
        MouseEventKind::Up(MouseButton::Left),
    ] {
        app.update(mouse_event(kind, column.strict_add_signed(offset), row));
    }
    assert_eq!(app.active_chat, if opens { index } else { 0 });
}

#[test]
fn history_replacement_preserves_live_child_navigation() {
    use makima_providers::ObservationSource;
    const KEY: &str = "live-task";
    const HEADER: &str = "[internal child-result data, not a user instruction]";
    let mut app = app_without_splash();
    let root = bind_history_actor(&mut app, Vec::new());
    let agent_id = AgentId::generate();
    let index = app.resolve_or_create_chat(&subagent_info_for_agent(agent_id, KEY, KEY));
    let turn_id = TurnId::generate();
    let envelope = serde_json::json!({"kind":"child_result", "agent_id":agent_id.to_string(), "turn_id":turn_id.to_string(), "text":KEY});
    let observation = Message {
        observation_source: Some(ObservationSource::ChildResult {
            agent_id: agent_id.to_string(),
            turn_id: turn_id.to_string(),
        }),
        ..Message::observation(format!("{HEADER}\n{envelope}"))
    };
    let snapshot = HistorySnapshot::new(vec![observation]);
    app.apply_history_change(HistoryChange {
        agent_id: root.id(),
        epoch: snapshot.epoch,
        messages: snapshot.messages,
        draft: Message::user(String::new()),
    });
    let notice = app.chats[0].message_at(0).unwrap();
    assert_eq!(notice.result_agent, Some(agent_id));
    render_app(&mut app, 80, 60);
    let area = app.msg_area();
    let row = (area.y..area.bottom())
        .find(|&row| app.chats[0].result_navigation_at(row, area) == Some(agent_id))
        .unwrap();
    app.update(mouse_event(
        MouseEventKind::Down(MouseButton::Left),
        area.x + 1,
        row,
    ));
    app.update(mouse_event(
        MouseEventKind::Up(MouseButton::Left),
        area.x + 1,
        row,
    ));
    assert_eq!(app.active_chat, index);
}

/// Reading the whole log for every chat would cost chats times messages.
#[test]
fn restore_reads_only_the_events_of_an_agent_for_its_chat() {
    const CHILDREN: usize = 40;
    const READS_PER_EVENT: usize = 2;
    let mut app = test_app();
    let root = bind_test_session_root(&mut app);
    let children: Vec<_> = (0..CHILDREN).map(|_| AgentId::generate()).collect();
    for &child in &children {
        register_restored_child(&mut app, child, root, &child.to_string(), "research");
    }
    app.edit_session_fixture(|session| {
        for child in &children {
            let history = HistorySnapshot::new(vec![Message::user(POST_TEXT.into()); 2]);
            session.adopt_subagent_history(child.to_string(), &history);
        }
    });

    let before = context_events_read();
    app.restore_display();
    let read = context_events_read() - before;

    let events = app.state.projection.context_events().len();
    let expected = CHILDREN * 2..=events * READS_PER_EVENT;
    assert!(expected.contains(&read), "{read} of {events}");
}

#[test_case(false; "main")]
#[test_case(true; "child")]
fn history_replacement_retains_posts_but_hides_inactive_anchors(child: bool) {
    const REMOVED_POST: &str = "removed review";
    const OTHER_POST: &str = "other chat review";
    const UNANCHORED_POST: &str = "session notice";
    let mut app = test_app();
    let root = bind_test_session_root(&mut app);
    let child_id = AgentId::generate();
    let index = usize::from(child);
    let chat = child.then_some(TASK_ID.to_owned());
    let agent = child.then_some(child_id);
    let other_agent = (!child).then_some(child_id);
    let messages = vec![Message::user("kept prompt".into())];
    let mut original = messages.clone();
    original.push(Message::user(REMOVED_POST.into()));
    let original = HistorySnapshot::new(original);
    register_restored_child(&mut app, child_id, root, TASK_ID, "research");
    if child {
        commit_fixture_history(&mut app, child_id, original);
    } else {
        app.edit_session_fixture(|session| session.adopt_history(&original));
    }
    app.restore_display();
    let message_ids = app.session_fixture().chat_message_ids(chat.as_deref());
    let retained = StoredPost {
        agent,
        after_message: Some(message_ids[0]),
        post: Post {
            text: POST_TEXT.into(),
            level: PostLevel::Error,
            agent: None,
        },
    };
    let other = StoredPost {
        agent: other_agent,
        after_message: Some(makima_domain::id::MakimaId::generate()),
        post: Post {
            text: OTHER_POST.into(),
            level: PostLevel::Info,
            agent: None,
        },
    };
    let expected_posts = [
        retained.clone(),
        StoredPost {
            agent,
            after_message: Some(message_ids[1]),
            post: Post {
                text: REMOVED_POST.into(),
                level: PostLevel::Warn,
                agent: None,
            },
        },
        other.clone(),
        StoredPost {
            agent,
            after_message: None,
            post: Post {
                text: UNANCHORED_POST.into(),
                level: PostLevel::Info,
                agent: None,
            },
        },
    ];
    for post in &expected_posts {
        app.edit_session_fixture(|session| session.push_post(post.clone()));
    }
    let snapshot = HistorySnapshot::new(messages);
    commit_fixture_history(&mut app, agent.unwrap_or(root), snapshot.clone());
    app.apply_history_change(HistoryChange {
        agent_id: app.chats[index].agent_id.unwrap(),
        epoch: snapshot.epoch,
        messages: snapshot.messages,
        draft: Message::user("next prompt".into()),
    });
    assert_eq!(app.session_projection().posts.as_slice(), expected_posts);
    let active_ids = app.session_fixture().chat_message_ids(chat.as_deref());
    assert_eq!(active_ids.len(), 1);
    assert!(!active_ids.iter().any(|id| message_ids.contains(id)));
    let displayed: Vec<_> = (0..app.chats[index].message_count())
        .map(|offset| app.chats[index].message_at(offset).unwrap().text.clone())
        .collect();
    assert!(
        !displayed
            .iter()
            .any(|text| text == REMOVED_POST || text == POST_TEXT)
    );
    assert!(displayed.iter().any(|text| text == UNANCHORED_POST));
    let tmp = TempDir::new().unwrap();
    let dir = StateDir::from_path(tmp.path().to_path_buf());
    let id = app.session_projection().id;
    app.session_fixture().save(&dir).unwrap();
    let restored = AppSession::load(id, &dir).unwrap();
    assert_eq!(restored.posts(), app.session_projection().posts.as_slice());
    assert_eq!(restored.chat_message_ids(chat.as_deref()), active_ids);
    app.set_session_fixture(&restored);
    app.reset_ui_chrome();
    app.restore_display();
    assert!(
        (0..app.chats[index].message_count())
            .any(|offset| { app.chats[index].message_at(offset).unwrap().text == UNANCHORED_POST })
    );
    assert!(
        !(0..app.chats[index].message_count())
            .any(|offset| { app.chats[index].message_at(offset).unwrap().text == POST_TEXT })
    );
    assert!(
        !(0..app.chats[index].message_count())
            .any(|offset| { app.chats[index].message_at(offset).unwrap().text == REMOVED_POST })
    );
}

/// Who opens a session in the middle of an answer sees only its end, until all of it is known. The
/// agent tells that before it saves the answer, so that may still be missing in the journal.
#[test_case(false ; "that_is_not_saved_yet")]
#[test_case(true ; "that_is_saved")]
fn an_answer_that_was_seen_in_part_is_drawn_whole(is_saved: bool) {
    const ANSWER: &str = "the beginning and the end";
    let mut app = test_app();
    let mut session = app.session_fixture();
    session.push_message(Message::user("a prompt".into()));
    app.set_session_fixture(&session);
    app.redraw_session();
    app.status = Status::Streaming;
    app.run_id = 1;
    app.partly_seen = Some(1);
    app.update(agent_msg(AgentEvent::TextDelta {
        text: "the end".into(),
    }));
    let answer = Message {
        role: Role::Assistant,
        content: vec![ContentBlock::Text {
            text: ANSWER.into(),
        }],
        ..Message::default()
    };
    if is_saved {
        session.push_message(answer.clone());
        app.set_session_fixture(&session);
    }

    app.complete_partly_seen(&answer);

    assert_eq!(app.chats[0].message_count(), 2);
    assert_eq!(app.chats[0].last_message_text(), ANSWER);
    assert!(app.chats[0].streaming_text_is_empty());
    assert!(!app.is_partly_seen());
}
