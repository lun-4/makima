use super::*;
use crate::support::BUNDLE;
use makima_lua::test_support::{PluginHostTestExt, background_reply};

const ATTACHED_TOOL: &str = "attachment_probe";

const NESTING_TOOL: &str = "attachment_nest";

const ATTACHMENT_DENIED: &str = "tool not available for this agent";

const ATTACHMENT_LUA: &str = r#"
    makima.api.register_tool({
        name = "attachment_probe", description = "Snapshot probe", enabled_by_default = false,
        schema = { type = "object", properties = {} },
        handler = function(_, ctx)
            local claim, err = ctx:tool_claim()
            assert(not err, err)
            return claim and makima.json.encode(claim) or "no claim"
        end,
    })
    makima.api.register_tool({
        name = "attachment_nest", description = "Nested dispatch probe",
        schema = { type = "object", properties = {} },
        handler = function(_, ctx)
            assert(ctx:tool_claim() == nil)
            local ok, err = assert(ctx:agent()):add_tool(ctx, "attachment_probe")
            assert(not ok and err)
            local result, call_err = makima.agent.call_tool(ctx, "attachment_probe", {})
            if not result then return { llm_output = call_err, is_error = true } end
            return result
        end,
    })
    makima.api.register_command({
        name = "attachment", tui_only = true, arguments = { raw = true },
        handler = function(opts, ctx)
            local root = assert(ctx:agent())
            assert(ctx:tool_claim() == nil)
            if opts.args == "remove" then
                assert(root:remove_tool(ctx, "attachment_probe"))
                assert(root:remove_tool(ctx, "attachment_probe"))
            else
                assert(root:add_tool(ctx, "attachment_probe"))
            end
            assert(not root:add_tool(ctx, "attachment_nest"))
        end,
    })
"#;

#[test_case::test_case(false, AgentMode::Build; "non_tui_root")]
#[test_case::test_case(true, AgentMode::Plan("/test/attachment-plan.md".into()); "mode_excludes_attachment")]
fn conditional_tool_respects_frontend_and_mode(tui: bool, mode: AgentMode) {
    smol::block_on(async {
        let registry = Arc::new(ToolRegistry::new());
        let host = PluginHost::new(BUNDLE, registry.clone()).unwrap();
        host.load_source("attachment_owner", ATTACHMENT_LUA)
            .unwrap();
        let (requests_tx, requests) = flume::unbounded();
        let (mut context, _events, _cancel) =
            support::ctx_with_provider(Arc::new(ScriptedProvider {
                requests: requests_tx,
            }));
        context.registry = registry;
        context.mode = mode;
        let mut definition = context.modes.current(&context.mode);
        if tui {
            definition.tools = Some(vec![NESTING_TOOL.into()]);
        }
        let config = support::effective_config(&context)
            .with_context(makima_agent::AgentContextSnapshot::new(context.cwd.clone()))
            .with_mode_def(Some(definition));
        let manager = AgentManagerHandle::new(Default::default()).unwrap();
        if tui {
            manager.enable_tool_attachments();
        }
        let root = manager
            .create_root_with_config(Some(config), Vec::new(), None, |_| {
                Ok::<_, String>(
                    Box::new(AttachmentBackend(context.clone())) as Box<dyn ActorBackend>
                )
            })
            .await
            .unwrap();
        let target = support::install_root(&host, root.clone(), context);
        let attach = run_command(&host.command_registry(), "/attachment", 0, Some(target));
        let result = bounded_at("try attachment", attach.recv_async())
            .await
            .unwrap();
        if tui {
            assert_eq!(result, Ok(()));
        } else {
            assert!(result.unwrap_err().contains("require a live TUI root"));
        }
        let ticket = root
            .actor()
            .unwrap()
            .submit(
                AgentInput::new("probe".into(), Vec::new()),
                None,
                String::new(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        let first = bounded_at("initial request", requests.recv_async())
            .await
            .unwrap();
        assert!(
            !support::tool_names(&first.tools)
                .iter()
                .any(|name| name == ATTACHED_TOOL)
        );
        first
            .reply
            .send(support::canned_tool_use(ATTACHED_TOOL, json!({})))
            .unwrap();
        let next = bounded_at("request after rejected tool", requests.recv_async())
            .await
            .unwrap();
        assert_eq!(next.tools, first.tools);
        let (output, error) = last_attachment_output(&next);
        assert!(error && output.contains(ATTACHMENT_DENIED), "{output}");
        next.reply.send(support::canned_reply("done")).unwrap();
        assert!(matches!(
            bounded_at("settle attachment test", ticket.wait()).await,
            TurnOutcome::Completed { .. }
        ));
        shutdown_manager(&manager).await;
    });
}

#[test]
fn conditional_tool_uses_answering_request_and_strips_nested_claims() {
    smol::block_on(async {
        let registry = Arc::new(ToolRegistry::new());
        let host = PluginHost::new(BUNDLE, registry.clone()).unwrap();
        host.load_source("attachment_owner", ATTACHMENT_LUA)
            .unwrap();
        host.load_source(
            "attachment_foreign",
            r#"
            makima.api.register_command({
                name = "attachment_foreign", tui_only = true,
                handler = function(_, ctx)
                    local root = assert(ctx:agent())
                    local ok, err = root:remove_tool(ctx, "attachment_probe")
                    assert(not ok and string.find(err, "owned by this plugin", 1, true))
                end,
            })
        "#,
        )
        .unwrap();
        let (requests_tx, requests) = flume::unbounded();
        let (mut context, _events, _cancel) =
            support::ctx_with_provider(Arc::new(ScriptedProvider {
                requests: requests_tx,
            }));
        context.registry = registry;
        context.timeouts.retry.base_delay = Duration::ZERO;
        context.timeouts.retry.max_delay = Duration::ZERO;
        let config = support::effective_config(&context)
            .with_context(makima_agent::AgentContextSnapshot::new(context.cwd.clone()));
        let manager = AgentManagerHandle::new(Default::default()).unwrap();
        manager.enable_tool_attachments();
        let root = manager
            .create_root_with_config(Some(config), Vec::new(), None, |_| {
                Ok::<_, String>(
                    Box::new(AttachmentBackend(context.clone())) as Box<dyn ActorBackend>
                )
            })
            .await
            .unwrap();
        let target = support::install_root(&host, root.clone(), context);
        let command = |cmd| run_command(&host.command_registry(), cmd, 0, Some(target.clone()));
        let actor = root.actor().unwrap();
        let ticket = actor
            .submit(
                AgentInput::new("probe".into(), Vec::new()),
                None,
                String::new(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        let request = || bounded_at("attachment provider request", requests.recv_async());
        let first = request().await.unwrap();
        assert_eq!(support::tool_names(&first.tools), [NESTING_TOOL]);
        assert_eq!(
            bounded_at("attach", command("/attachment").recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        assert_eq!(
            bounded_at(
                "foreign remove",
                command("/attachment_foreign").recv_async()
            )
            .await
            .unwrap(),
            Ok(())
        );
        first
            .fail
            .send(AgentError::Transport {
                message: "scripted retry".into(),
                retry: Some(RetryKind::Connect),
            })
            .unwrap();
        let retry = request().await.unwrap();
        assert_eq!(retry.operation_id, first.operation_id);
        assert_eq!(retry.attempt, first.attempt + 1);
        assert_eq!(retry.tools, first.tools);
        retry
            .reply
            .send(support::canned_tool_use(ATTACHED_TOOL, json!({})))
            .unwrap();
        let exposed = request().await.unwrap();
        assert_ne!(exposed.operation_id, first.operation_id);
        assert_eq!(
            support::tool_names(&exposed.tools),
            [NESTING_TOOL, ATTACHED_TOOL]
        );
        let (output, error) = last_attachment_output(&exposed);
        assert!(error && output.contains(ATTACHMENT_DENIED), "{output}");
        exposed
            .reply
            .send(support::canned_tool_use(NESTING_TOOL, json!({})))
            .unwrap();
        let direct = request().await.unwrap();
        assert_eq!(last_attachment_output(&direct), ("no claim", false));
        direct
            .reply
            .send(support::canned_tool_use(ATTACHED_TOOL, json!({})))
            .unwrap();
        let replacing = request().await.unwrap();
        let (output, error) = last_attachment_output(&replacing);
        assert!(!error, "{output}");
        let first_claim: Value = serde_json::from_str(output).unwrap();
        assert_eq!(first_claim["turn_id"], ticket.turn_id().to_string());
        assert_eq!(first_claim["current"], true);
        assert_eq!(
            bounded_at("idempotent attach", command("/attachment").recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        replacing
            .reply
            .send(support::canned_tool_use(ATTACHED_TOOL, json!({"round": 2})))
            .unwrap();
        let old = request().await.unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(last_attachment_output(&old).0).unwrap(),
            first_claim
        );
        assert_eq!(
            bounded_at("detach", command("/attachment remove").recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        assert_eq!(
            bounded_at("reattach", command("/attachment").recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        old.reply
            .send(support::canned_tool_use(ATTACHED_TOOL, json!({"round": 3})))
            .unwrap();
        let new = request().await.unwrap();
        let historical: Value = serde_json::from_str(last_attachment_output(&new).0).unwrap();
        assert_eq!(historical["activation"], first_claim["activation"]);
        assert_eq!(historical["current"], false);
        assert_eq!(new.tools, exposed.tools);
        new.reply
            .send(support::canned_tool_use(ATTACHED_TOOL, json!({"round": 4})))
            .unwrap();
        let revoked = request().await.unwrap();
        let after_reattach: Value =
            serde_json::from_str(last_attachment_output(&revoked).0).unwrap();
        assert_ne!(after_reattach["activation"], first_claim["activation"]);
        assert_eq!(after_reattach["turn_id"], first_claim["turn_id"]);
        assert_eq!(after_reattach["current"], true);
        host.unload("attachment_owner").unwrap();
        revoked
            .reply
            .send(support::canned_tool_use(ATTACHED_TOOL, json!({"round": 5})))
            .unwrap();
        let hidden = request().await.unwrap();
        // The attachment goes with its owner. The owner's own tool stays in
        // the tool list the agent recorded, and is refused when called.
        assert_eq!(support::tool_names(&hidden.tools), [NESTING_TOOL]);
        assert!(last_attachment_output(&hidden).1);
        hidden.reply.send(support::canned_reply("done")).unwrap();
        assert!(matches!(
            bounded_at("settle attachment test", ticket.wait()).await,
            TurnOutcome::Completed { .. }
        ));
        shutdown_manager(&manager).await;
    });
}

const FORK_STRATEGY: &str = "pr_attachment_fork";

const FORK_PROMPT: &str = "call the parent attachment";

const FORK_HANDOFF: &str = "attachment handoff";

const FORK_SEED_QUESTION: &str = "seeded attachment question";

const FORK_SEED_ANSWER: &str = "seeded attachment answer";

/// An idle compaction assembles its request under its lease, so a fork its
/// strategy makes carries the root's attachment under the same id and the
/// fork's call reaches it.
#[test]
fn fork_calls_parent_attachment() {
    smol::block_on(async {
        let registry = Arc::new(ToolRegistry::new());
        let host = PluginHost::new(BUNDLE, registry.clone()).unwrap();
        host.load_source("attachment_owner", ATTACHMENT_LUA)
            .unwrap();
        host.load_source(
            "attachment_fork",
            &format!(
                r#"
                makima.compaction.register("{FORK_STRATEGY}", function(agent, ctx)
                    local fork = assert(agent:fork(ctx, {{ temporary = true }}))
                    local result = assert(assert(fork:send(ctx, "{FORK_PROMPT}", {{ when = "idle" }})):wait(ctx))
                    assert(agent:replace_history(ctx, {{ {{ role = "user", content = {{ {{ type = "text", text = result.text }} }} }} }}))
                end)
            "#
            ),
        )
        .unwrap();
        let (requests_tx, requests) = flume::unbounded();
        let (mut context, _events, _cancel) =
            support::ctx_with_provider(Arc::new(ScriptedProvider {
                requests: requests_tx,
            }));
        context.registry = registry;
        let config = support::effective_config(&context)
            .with_context(makima_agent::AgentContextSnapshot::new(context.cwd.clone()))
            .with_compaction(Some(FORK_STRATEGY.into()));
        let manager = AgentManagerHandle::new(Default::default()).unwrap();
        manager.enable_tool_attachments();
        let root = manager
            .create_root_with_config(
                Some(config),
                vec![
                    Message::user(FORK_SEED_QUESTION.into()),
                    support::canned_reply(FORK_SEED_ANSWER).message,
                ],
                None,
                |_| {
                    Ok::<_, String>(
                        Box::new(AttachmentBackend(context.clone())) as Box<dyn ActorBackend>
                    )
                },
            )
            .await
            .unwrap();
        let target = support::install_root(&host, root.clone(), context);
        assert_eq!(
            bounded_at(
                "attach",
                run_command(&host.command_registry(), "/attachment", 0, Some(target)).recv_async()
            )
            .await
            .unwrap(),
            Ok(())
        );
        let compacted = root.actor().unwrap().push_compact(1, None).unwrap();
        let request = || bounded_at("fork provider request", requests.recv_async());
        let first = request().await.unwrap();
        assert!(first.mentions(FORK_PROMPT));
        assert!(support::tool_names(&first.tools).contains(&ATTACHED_TOOL.to_owned()));
        first
            .reply
            .send(support::canned_tool_use(ATTACHED_TOOL, json!({})))
            .unwrap();
        let answered = request().await.unwrap();
        let (output, error) = last_attachment_output(&answered);
        assert!(!error, "{output}");
        answered
            .reply
            .send(support::canned_reply(FORK_HANDOFF))
            .unwrap();
        assert_eq!(
            bounded_at("attachment fork compaction", compacted.wait())
                .await
                .status(),
            CompactionStatus::Completed
        );
        shutdown_manager(&manager).await;
    });
}

const BTW_QUESTION: &str = "/btw side question";

const BTW_ANSWER: &str = "side answer";

/// `/btw` sends what the agent's next request would: the attached tool and
/// the tool results coalesced, with the lineage counting the coalesced
/// messages the last request sent.
#[test]
fn btw_sends_the_next_request_with_attachments() {
    smol::block_on(async {
        let registry = Arc::new(ToolRegistry::new());
        let mut host = PluginHost::new(BUNDLE, registry.clone()).unwrap();
        host.load_builtin("btw");
        host.load_source("attachment_owner", ATTACHMENT_LUA)
            .unwrap();
        let (requests_tx, requests) = flume::unbounded();
        let (mut context, _events, _cancel) =
            support::ctx_with_provider(Arc::new(ScriptedProvider {
                requests: requests_tx,
            }));
        context.registry = registry;
        let config = support::effective_config(&context)
            .with_context(makima_agent::AgentContextSnapshot::new(context.cwd.clone()));
        let manager = AgentManagerHandle::new(Default::default()).unwrap();
        manager.enable_tool_attachments();
        let tool_use = |id: &str| ContentBlock::ToolUse {
            id: id.into(),
            name: NESTING_TOOL.into(),
            input: json!({}),
            thought_signature: None,
        };
        let tool_result = |id: &str| Message {
            role: Role::User,
            content: vec![ContentBlock::ToolResult {
                tool_use_id: id.into(),
                content: FIRST_REPLY.into(),
                is_error: false,
            }],
            ..Default::default()
        };
        let seed = vec![
            Message::user(SEED.into()),
            Message {
                role: Role::Assistant,
                content: vec![tool_use("a"), tool_use("b")],
                ..Default::default()
            },
            tool_result("a"),
            tool_result("b"),
            support::canned_reply(SECOND_REPLY).message,
        ];
        let root = manager
            .create_root_with_config(Some(config), seed, None, |_| {
                Ok::<_, String>(
                    Box::new(AttachmentBackend(context.clone())) as Box<dyn ActorBackend>
                )
            })
            .await
            .unwrap();
        let target = support::install_root(&host, root.clone(), context);
        assert_eq!(
            bounded_at(
                "attach",
                run_command(
                    &host.command_registry(),
                    "/attachment",
                    0,
                    Some(target.clone())
                )
                .recv_async()
            )
            .await
            .unwrap(),
            Ok(())
        );
        let ticket = root
            .actor()
            .unwrap()
            .submit(
                AgentInput::new(NEXT_PROMPT.into(), Vec::new()),
                None,
                String::new(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        let normal = bounded_at("normal request", requests.recv_async())
            .await
            .unwrap();
        assert!(support::tool_names(&normal.tools).contains(&ATTACHED_TOOL.to_owned()));
        normal
            .reply
            .send(support::canned_reply(FINAL_REPLY))
            .unwrap();
        assert!(matches!(
            bounded_at("normal turn", ticket.wait()).await,
            TurnOutcome::Completed { .. }
        ));
        let answer = smol::spawn(
            background_reply(
                &host.command_registry(),
                BTW_QUESTION,
                Arc::default(),
                target,
            )
            .await
            .unwrap(),
        );
        let btw = bounded_at("btw request", requests.recv_async())
            .await
            .unwrap();
        assert_eq!(btw.tools, normal.tools);
        assert_eq!(btw.system, normal.system);
        assert_eq!(btw.options, normal.options);
        assert!(btw.messages.starts_with(&normal.messages));
        assert_eq!(btw.previous.as_ref().unwrap().shared, normal.messages.len());
        btw.reply.send(support::canned_reply(BTW_ANSWER)).unwrap();
        assert_eq!(
            bounded_at("btw answer", answer).await.unwrap().as_deref(),
            Some(BTW_ANSWER)
        );
        shutdown_manager(&manager).await;
    });
}

const LIVE_FORK_TOOL: &str = "attachment_fork_now";

const LIVE_FORK_REPLY: &str = "forked";

/// A fork made from the root's own running turn assembles under that turn,
/// so its first request carries the root's attachment like the root's.
#[test]
fn fork_from_running_turn_carries_attachment() {
    smol::block_on(async {
        let registry = Arc::new(ToolRegistry::new());
        let host = PluginHost::new(BUNDLE, registry.clone()).unwrap();
        host.load_source(
            "attachment_owner",
            &format!(
                r#"{ATTACHMENT_LUA}
                makima.api.register_tool({{
                    name = "{LIVE_FORK_TOOL}", description = "Forks the agent from its own turn",
                    schema = {{ type = "object", properties = {{}} }},
                    handler = function(_, ctx)
                        local fork = assert(assert(ctx:agent()):fork(ctx, {{ temporary = true }}))
                        local result = assert(assert(fork:send(ctx, "{FORK_PROMPT}", {{ when = "idle" }})):wait(ctx))
                        return result.text
                    end,
                }})
            "#
            ),
        )
        .unwrap();
        let (requests_tx, requests) = flume::unbounded();
        let (mut context, _events, _cancel) =
            support::ctx_with_provider(Arc::new(ScriptedProvider {
                requests: requests_tx,
            }));
        context.registry = registry;
        let config = support::effective_config(&context)
            .with_context(makima_agent::AgentContextSnapshot::new(context.cwd.clone()));
        let manager = AgentManagerHandle::new(Default::default()).unwrap();
        manager.enable_tool_attachments();
        let root = manager
            .create_root_with_config(Some(config), Vec::new(), None, |_| {
                Ok::<_, String>(
                    Box::new(AttachmentBackend(context.clone())) as Box<dyn ActorBackend>
                )
            })
            .await
            .unwrap();
        let target = support::install_root(&host, root.clone(), context);
        assert_eq!(
            bounded_at(
                "attach",
                run_command(&host.command_registry(), "/attachment", 0, Some(target)).recv_async()
            )
            .await
            .unwrap(),
            Ok(())
        );
        let ticket = root
            .actor()
            .unwrap()
            .submit(
                AgentInput::new("probe".into(), Vec::new()),
                None,
                String::new(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        let request = || bounded_at("live fork request", requests.recv_async());
        let first = request().await.unwrap();
        assert!(support::tool_names(&first.tools).contains(&ATTACHED_TOOL.to_owned()));
        first
            .reply
            .send(support::canned_tool_use(LIVE_FORK_TOOL, json!({})))
            .unwrap();
        let fork = request().await.unwrap();
        assert!(fork.mentions(FORK_PROMPT));
        assert_eq!(fork.tools, first.tools);
        fork.reply
            .send(support::canned_reply(LIVE_FORK_REPLY))
            .unwrap();
        request()
            .await
            .unwrap()
            .reply
            .send(support::canned_reply(FORK_HANDOFF))
            .unwrap();
        assert!(matches!(
            bounded_at("live fork turn", ticket.wait()).await,
            TurnOutcome::Completed { .. }
        ));
        shutdown_manager(&manager).await;
    });
}
