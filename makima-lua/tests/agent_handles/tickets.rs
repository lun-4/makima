use super::*;
use makima_agent::test_util::TINY_PNG;

const SYSTEM: &str = "deterministic child system";

const CAPTURE_TOOL: &str = "capture_result";

const CAPTURE_REPLY: &str = "structured response committed";

const PROVIDER_ERROR: &str = "provider unavailable";

#[test_case::test_case(Some(AgentError::Api { status: 400, message: OVERFLOW_ERROR.into(), retry_after: None, overflow: true, retry: None }), "failed", "context_overflow", OVERFLOW_ERROR ; "context_overflow")]
#[test_case::test_case(Some(AgentError::api(500, PROVIDER_ERROR)), "failed", "provider", PROVIDER_ERROR ; "provider")]
#[test_case::test_case(None, "cancelled", "cancelled", "" ; "cancelled")]
fn turn_result_error_has_kind(
    failure: Option<AgentError>,
    status: &str,
    kind: &str,
    message: &str,
) {
    smol::block_on(async {
        let cancel = failure.is_none();
        let fixture = Fixture::start(
            "pr_turn_error_kind",
            &format!(
                r#"
            local child = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true, tools = {{}} }}))
            local turn = assert(child:send(ctx, "report the error kind", {{ when = "idle" }}))
            if {cancel} then assert(turn:cancel(ctx)) end
            local result = assert(turn:wait(ctx))
            local message = result.error.message
            assert(result.status == "{status}" and result.error.kind == "{kind}", result.error.kind .. ": " .. tostring(message))
            assert(({message:?} == "" and message == nil) or message:find({message:?}, 1, true), tostring(message))
            assert(child:close(ctx))
        "#
            ),
        );
        let _failed_request = match failure {
            Some(error) => {
                let request = fixture.request().await;
                request.fail.send(error).unwrap();
                Some(request)
            }
            None => None,
        };
        fixture.finish().await;
    });
}

#[test_case::test_case(0; "zero_timeout")]
#[test_case::test_case(1; "positive_timeout")]
fn turn_wait_timeout_keeps_the_ticket_recoverable(timeout: u64) {
    smol::block_on(async {
        let expected_err = if timeout == 0 {
            "nil".to_owned()
        } else {
            format!("{TURN_WAIT_TIMEOUT:?}")
        };
        let tool = if timeout == 0 {
            "pr7_prompt_zero"
        } else {
            "pr7_prompt_positive"
        };
        let fixture = Fixture::start(
            tool,
            &format!(
                r#"
            local child = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true, tools = {{}} }}))
            assert(not pcall(child.send, child, ctx, "missing when", {{}}))
            local untouched = assert(child:status(ctx))
            assert(untouched.queued == 0 and untouched.active_turn == nil)
            local ticket = assert(child:send(ctx, "held prompt", {{ when = "idle" }}))
            local result, err = ticket:wait(ctx, {{ timeout = {timeout} }})
            assert(result == nil and err == {expected_err})
            assert(ticket:agent_id() == child:id())
            assert(ticket:result(ctx) == nil)
            local checkpoint = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true, tools = {{}} }}))
            assert(assert(assert(checkpoint:send(ctx, "timeout observed", {{ when = "idle" }})):wait(ctx)).text == "{SECOND_REPLY}")
            local recovered = assert(ticket:wait(ctx))
            assert(recovered.text == "{FIRST_REPLY}" and recovered.status == "completed")
            assert(assert(ticket:result(ctx)).text == recovered.text)
            assert(assert(assert(child:send(ctx, "successful prompt", {{ when = "idle" }})):wait(ctx)).text == "{SECOND_REPLY}")
            assert(child:close(ctx))
            assert(checkpoint:close(ctx))
        "#
            ),
        );
        let a = fixture.request().await;
        let b = fixture.request().await;
        let (held, checkpoint) = if a.mentions("held prompt") {
            (a, b)
        } else {
            (b, a)
        };
        assert!(checkpoint.mentions("timeout observed"));
        assert!(
            !held.reply.is_disconnected(),
            "timeout cancelled the admitted turn"
        );
        held.reply.send(support::canned_reply(FIRST_REPLY)).unwrap();
        checkpoint
            .reply
            .send(support::canned_reply(SECOND_REPLY))
            .unwrap();
        let successful = fixture.request().await;
        assert!(successful.mentions("successful prompt"));
        successful
            .reply
            .send(support::canned_reply(SECOND_REPLY))
            .unwrap();
        fixture.finish().await;
    });
}

#[test_case::test_case(r#"{ { media_type = "image/bmp", data = PNG } }"#, "unsupported image media_type"; "unsupported_media_type")]
#[test_case::test_case(r#"{ { media_type = "image/png", data = "!!!not base64!!!" } }"#, "not valid base64"; "data_not_base64")]
#[test_case::test_case(r#"{ { media_type = "image/png", data = string.rep("AAAA", 20 * 1024 * 1024 / 3 + 1) } }"#, "exceeds 20MB limit"; "too_large")]
#[test_case::test_case(r#"{ media_type = "image/png", data = PNG }"#, "a list of images"; "one_image_instead_of_a_list")]
fn send_admits_no_turn_with_a_bad_image(images: &str, expected: &str) {
    smol::block_on(async {
        let fixture = Fixture::start(
            "bad_image",
            &format!(
                r#"
            local PNG = "{TINY_PNG}"
            local child = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true, tools = {{}} }}))
            local ok, turn, err = pcall(child.send, child, ctx, "what is this?", {{ when = "idle", images = {images} }})
            if not ok then
                turn, err = nil, tostring(turn)
            end
            assert(turn == nil and err:find("{expected}", 1, true), err)
            local status = assert(child:status(ctx))
            assert(status.queued == 0 and status.active_turn == nil)
            assert(child:close(ctx))
        "#
            ),
        );
        fixture.finish().await;
    });
}

#[test]
fn public_agent_tickets_retain_exact_results_across_queued_turns() {
    smol::block_on(async {
        let busy_error = AgentApiError::AgentBusy.message();
        let fixture = Fixture::start(
            "pr5_ticket_roundtrip",
            &format!(
                r#"
            local child = assert(makima.agent.spawn(ctx, {{
                inherit_provider = true, system = "{SYSTEM}", model = {{ thinking = "off" }}, silent = true, tools = {{}},
            }}))
            local id = assert(child:id())
            assert(assert(makima.agent.get(ctx, assert(child:ref()))):id() == id)
            local first = assert(child:send(ctx, "first prompt", {{ when = "idle" }}))
            local busy, busy_err = child:send(ctx, "must not run", {{ when = "idle" }})
            assert(busy == nil and busy_err == {busy_error:?}, busy_err)
            local second = assert(child:send(ctx, "second prompt", {{ when = "queue" }}))
            assert(first:id() ~= second:id())
            assert(first:agent_id() == id and second:agent_id() == id)
            local pending, pending_err = second:result(ctx)
            assert(pending == nil and pending_err == nil)
            local invalid, invalid_err = first:wait(ctx, {{ timeout = 0 }})
            assert(invalid == nil and invalid_err == nil)
            local checkpoint = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true, tools = {{}} }}))
            assert(assert(assert(checkpoint:send(ctx, "checks complete", {{ when = "idle" }})):wait(ctx)).text == "checks complete")
            assert(checkpoint:close(ctx))
            assert(assert(first:wait(ctx)).text == "{FIRST_REPLY}")
            assert(assert(second:wait(ctx)).text == "{SECOND_REPLY}")
            assert(assert(first:result(ctx)).text == "{FIRST_REPLY}")
            assert(assert(first:wait(ctx)).text == "{FIRST_REPLY}")
            assert(assert(second:result(ctx)).text == "{SECOND_REPLY}")
            assert(child:close(ctx))
        "#
            ),
        );
        let request_a = fixture.request().await;
        let request_b = fixture.request().await;
        let (first, checkpoint) = if request_a.mentions("first prompt") {
            (request_a, request_b)
        } else {
            (request_b, request_a)
        };
        assert!(checkpoint.mentions("checks complete"));
        checkpoint
            .reply
            .send(support::canned_reply("checks complete"))
            .unwrap();
        assert_eq!(first.model, support::default_model().id.to_string());
        assert_eq!(
            first.options.thinking,
            makima_providers::ThinkingConfig::Off
        );
        assert!(!first.options.fast);
        assert!(first.system.contains(SYSTEM));
        assert!(support::tool_names(&first.tools).is_empty());
        assert!(first.mentions("first prompt"));
        assert!(
            fixture.requests.is_empty(),
            "queued turn started before gated turn finished"
        );
        first
            .reply
            .send(support::canned_reply(FIRST_REPLY))
            .unwrap();
        let second = fixture.request().await;
        let history = serde_json::to_string(&second.messages).unwrap();
        assert!(history.contains(FIRST_REPLY));
        assert!(history.contains("second prompt"));
        assert!(!history.contains("must not run"));
        second
            .reply
            .send(support::canned_reply(SECOND_REPLY))
            .unwrap();
        fixture.finish().await;
    });
}

#[test]
fn public_agent_model_change_controls_next_request_without_losing_history() {
    smol::block_on(async {
        let stale_error = AgentApiError::StaleTurn.message();
        let fixture = Fixture::start(
            "pr5_model_change",
            &format!(
                r#"
            local child = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true, tools = {{}} }}))
            local first = assert(child:send(ctx, "before model change", {{ when = "idle" }}))
            assert(assert(first:wait(ctx)).text == "{FIRST_REPLY}")
            assert(child:set_model(ctx, "{UPDATED_MODEL}"))
            local second = assert(child:send(ctx, "after model change", {{ when = "idle", after_turn = first:id() }}))
            assert(assert(second:wait(ctx)).text == "{SECOND_REPLY}")
            local stale, stale_err = child:send(ctx, "stale checkpoint must not run", {{ when = "idle", after_turn = first:id() }})
            assert(stale == nil and stale_err == {stale_error:?}, stale_err)
            local transcript = assert(child:transcript(ctx, {{ through_turn = first:id(), last_messages = 100, max_bytes = 65536 }}))
            assert(transcript.through_turn == first:id())
            assert(transcript.truncated == false)
            assert(#transcript.messages == 2)
            local latest = assert(child:transcript(ctx, {{ last_messages = 1, max_bytes = 65536 }}))
            assert(latest.truncated == true and #latest.messages == 1)
            assert(latest.omitted_messages >= 3)
            assert(assert(first:result(ctx)).text == "{FIRST_REPLY}")
            assert(child:close(ctx))
        "#
            ),
        );
        let first = fixture.request().await;
        assert_eq!(first.model, support::default_model().id.to_string());
        first
            .reply
            .send(support::canned_reply(FIRST_REPLY))
            .unwrap();
        let second = fixture.request().await;
        assert_eq!(second.model, UPDATED_MODEL);
        let history = serde_json::to_string(&second.messages).unwrap();
        assert!(history.contains(FIRST_REPLY));
        assert!(history.contains("after model change"));
        second
            .reply
            .send(support::canned_reply(SECOND_REPLY))
            .unwrap();
        fixture.finish().await;
    });
}

#[test_case::test_case(Some(SYSTEM); "custom_system")]
#[test_case::test_case(None; "empty_custom_system")]
fn public_child_mode_change_reaches_the_model_after_queued_turns(custom: Option<&str>) {
    const OWNER: &str = "pr160_mode_system";
    const COMMAND: &str = "/pr160_mode_system";
    const OLD_MODE: &str = "pr160_old_mode";
    const NEW_MODE: &str = "pr160_new_mode";
    const OLD_PROMPT: &str = "old mode directive";
    const NEW_PROMPT: &str = "new mode directive";
    const MODEL_IDENTITY: &str =
        "# Model identity\n- Model: claude-sonnet-4-20250514\n- Provider: anthropic";
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            OWNER,
            FixtureOptions {
                mode: Some(AgentMode::Custom(ModeId::parse(OLD_MODE))),
                modes: vec![
                    makima_agent::ModeDefSpec {
                        name: OLD_MODE.into(),
                        system_prompt: Some(OLD_PROMPT.into()),
                        ..Default::default()
                    },
                    makima_agent::ModeDefSpec {
                        name: NEW_MODE.into(),
                        system_prompt: Some(NEW_PROMPT.into()),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            },
            "",
        );
        assert_eq!(
            bounded_at("mode setup", fixture.completed.recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        bounded_at("mode root settlement", fixture.root_ticket.wait()).await;
        let system_option = custom
            .map(|system| format!("system = {system:?},"))
            .unwrap_or_default();
        fixture._host.load_source(OWNER, &format!(r#"
            makima.api.register_command({{
                name = "{COMMAND}", tui_only = false,
                handler = function(_, ctx)
                    local child = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true, tools = {{}}, {system_option} }}))
                    local first = assert(child:send(ctx, "old mode first", {{ when = "idle" }}))
                    local queued = assert(child:send(ctx, "old mode queued", {{ when = "queue" }}))
                    assert(child:set_mode(ctx, "{NEW_MODE}") == "{NEW_MODE}")
                    assert(assert(first:wait(ctx)).text == "{FIRST_REPLY}")
                    assert(assert(queued:wait(ctx)).text == "{SECOND_REPLY}")
                    local latest = assert(child:send(ctx, "new mode turn", {{ when = "idle" }}))
                    assert(assert(latest:wait(ctx)).text == "{FIRST_REPLY}")
                    assert(assert(first:result(ctx)).text == "{FIRST_REPLY}")
                    assert(child:close(ctx))
                end,
            }})
        "#)).unwrap();
        let command = run_command(&fixture._host.command_registry(), COMMAND, 0, None);
        let expected = custom.map_or_else(
            || OLD_PROMPT.to_owned(),
            |system| format!("{OLD_PROMPT}\n\n{system}"),
        );
        for (noted, reply) in [
            (false, FIRST_REPLY),
            (false, SECOND_REPLY),
            (true, FIRST_REPLY),
        ] {
            let request =
                request_with_command_diagnostics(&fixture.requests, &command, "child mode request")
                    .await;
            assert_eq!(request.system, format!("{expected}\n\n{MODEL_IDENTITY}"));
            let told = request.messages.iter().any(|message| {
                message.is_system_note()
                    && message
                        .first_text_content()
                        .is_some_and(|text| text.contains(NEW_PROMPT))
            });
            assert_eq!(told, noted);
            request.reply.send(support::canned_reply(reply)).unwrap();
        }
        assert_eq!(
            bounded_at("mode command completion", command.recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        assert!(fixture.requests.is_empty());
        shutdown_manager(&fixture.manager).await;
    });
}

#[test]
fn required_output_schema_rejects_excluded_mode_without_allocating_and_preserves_mode() {
    const OWNER: &str = "pr160_schema_policy";
    const COMMAND: &str = "/pr160_schema_policy";
    const DENIED_MODE: &str = "pr160_schema_denied";
    const ALLOWED_MODE: &str = "pr160_schema_allowed";
    const POLICY_ERROR: &str =
        "output_schema requires tool 'structured_output' but the selected mode excludes it";
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            OWNER,
            FixtureOptions {
                mode: Some(AgentMode::Custom(ModeId::parse(DENIED_MODE))),
                modes: vec![
                    makima_agent::ModeDefSpec {
                        name: DENIED_MODE.into(),
                        tools: Some(vec![OWNER.into()]),
                        ..Default::default()
                    },
                    makima_agent::ModeDefSpec {
                        name: ALLOWED_MODE.into(),
                        tools: Some(vec!["structured_output".into()]),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            },
            "",
        );
        assert_eq!(
            bounded_at("schema setup", fixture.completed.recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        bounded_at("schema root settlement", fixture.root_ticket.wait()).await;
        fixture._host.load_source(OWNER, &format!(r#"
            makima.api.register_command({{
                name = "{COMMAND}", tui_only = false,
                handler = function(_, ctx)
                    local opts = {{ inherit_provider = true, silent = true, output_schema = {{ type = "object", properties = {{ answer = {{ type = "integer" }} }}, required = {{ "answer" }} }} }}
                    local before = #assert(makima.agent.list(ctx))
                    local rejected, policy_err = makima.agent.spawn(ctx, opts)
                    assert(rejected == nil and policy_err == {POLICY_ERROR:?}, policy_err)
                    assert(#assert(makima.agent.list(ctx)) == before)
                    local root = assert(ctx:agent())
                    assert(root:set_mode(ctx, "{ALLOWED_MODE}") == "{ALLOWED_MODE}")
                    local child = assert(makima.agent.spawn(ctx, opts))
                    local mode, err = child:set_mode(ctx, "{DENIED_MODE}")
                    assert(mode == nil and err == {POLICY_ERROR:?}, err)
                    assert(assert(child:config(ctx)).mode == "{ALLOWED_MODE}")
                    local controlled = assert(makima.agent.get(ctx, assert(child:ref())))
                    local changed, change_err = controlled:set_mode(ctx, "{DENIED_MODE}")
                    assert(changed == nil and change_err == {POLICY_ERROR:?}, change_err)
                    assert(assert(controlled:config(ctx)).mode == "{ALLOWED_MODE}")
                    local turn = assert(child:send(ctx, "required schema under allowed mode", {{ when = "idle" }}))
                    local result = assert(turn:wait(ctx))
                    assert(result.status == "completed" and result.captured.answer == 42)
                    assert(child:close(ctx))
                    assert(assert(turn:result(ctx)).captured.answer == 42)
                end,
            }})
        "#)).unwrap();
        let command = run_command(&fixture._host.command_registry(), COMMAND, 0, None);
        let request =
            request_with_command_diagnostics(&fixture.requests, &command, "allowed schema request")
                .await;
        assert_eq!(
            support::tool_names(&request.tools),
            vec!["structured_output"]
        );
        assert!(request.mentions("required schema under allowed mode"));
        request
            .reply
            .send(support::canned_tool_use(
                "structured_output",
                json!({ "answer": 42 }),
            ))
            .unwrap();
        let completion = request_with_command_diagnostics(
            &fixture.requests,
            &command,
            "allowed schema completion",
        )
        .await;
        completion
            .reply
            .send(support::canned_reply(CAPTURE_REPLY))
            .unwrap();
        assert_eq!(
            bounded_at("schema command completion", command.recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        assert!(fixture.requests.is_empty());
        shutdown_manager(&fixture.manager).await;
    });
}

#[test]
fn trusted_ticket_reads_survive_close_from_fresh_command_context() {
    smol::block_on(async {
        let fixture = Fixture::start("pr5_retained_root", "");
        assert_eq!(
            bounded_at(
                "integration channel receive",
                fixture.completed.recv_async()
            )
            .await
            .unwrap(),
            Ok(())
        );
        let rx = fixture.requests.clone();
        let (template, _events, _cancel) = support::ctx_with_canned_provider();
        let handle = fixture._host.event_handle();
        handle.install_orchestration_services(Arc::new(RegisteredOrchestrationTargets::new(vec![
            TrustedTarget {
                target: fixture.manager.root().unwrap(),
                template,
            },
        ])));
        fixture._host.load_source("pr5_retained_ticket", r#"
            local child, first, second
            makima.api.register_command({
                name = "/pr5_retained_begin", tui_only = false,
                handler = function(_, ctx)
                    child = assert(makima.agent.spawn(ctx, { inherit_provider = true, silent = true, tools = {} }))
                    first = assert(child:send(ctx, "terminal history", { when = "idle" }))
                    assert(assert(first:wait(ctx)).text == "terminal reply")
                    second = assert(child:send(ctx, "active history", { when = "idle" }))
                end,
            })
            makima.api.register_command({
                name = "/pr5_retained_inspect", tui_only = false,
                handler = function(_, ctx)
                    local transcript = assert(child:transcript(ctx, { last_messages = 100, max_bytes = 65536 }))
                    assert(#transcript.messages == 2)
                    assert(transcript.through_turn == first:id())
                    local checkpoint = assert(makima.agent.spawn(ctx, { inherit_provider = true, silent = true, tools = {} }))
                    assert(assert(assert(checkpoint:send(ctx, "transcript inspected", { when = "idle" })):wait(ctx)).text == "inspected")
                    assert(checkpoint:close(ctx))
                    assert(assert(second:wait(ctx)).text == "active reply")
                    assert(child:close(ctx))
                end,
            })
            makima.api.register_command({
                name = "/pr5_retained_verify", tui_only = false,
                handler = function(_, ctx)
                    for _ = 1, 3 do
                        assert(assert(first:result(ctx)).text == "terminal reply")
                        assert(assert(first:wait(ctx)).text == "terminal reply")
                        assert(assert(second:result(ctx)).text == "active reply")
                        assert(assert(second:wait(ctx)).text == "active reply")
                    end
                end,
            })
        "#).unwrap();
        let begin = run_command(
            &fixture._host.command_registry(),
            "/pr5_retained_begin",
            0,
            None,
        );
        let terminal = request_with_command_diagnostics(&rx, &begin, "terminal request").await;
        terminal
            .reply
            .send(support::canned_reply("terminal reply"))
            .unwrap();
        let active = request_with_command_diagnostics(&rx, &begin, "active request").await;
        assert_eq!(begin.recv_timeout(HANG_GUARD).unwrap(), Ok(()));
        let inspect = run_command(
            &fixture._host.command_registry(),
            "/pr5_retained_inspect",
            0,
            None,
        );
        let checkpoint =
            request_with_command_diagnostics(&rx, &inspect, "checkpoint request").await;
        assert!(checkpoint.mentions("transcript inspected"));
        checkpoint
            .reply
            .send(support::canned_reply("inspected"))
            .unwrap();
        active
            .reply
            .send(support::canned_reply("active reply"))
            .unwrap();
        assert_eq!(inspect.recv_timeout(HANG_GUARD).unwrap(), Ok(()));
        assert_eq!(
            run_command(
                &fixture._host.command_registry(),
                "/pr5_retained_verify",
                0,
                None
            )
            .recv_timeout(HANG_GUARD)
            .unwrap(),
            Ok(())
        );
        shutdown_manager(&fixture.manager).await;
    });
}

#[test]
fn public_output_schema_retries_invalid_reports_and_resets_each_turn() {
    smol::block_on(async {
        let fixture = Fixture::start(
            "pr5_schema_retry",
            r#"
            local child = assert(makima.agent.spawn(ctx, {
                inherit_provider = true, silent = true,
                output_schema = { type = "object", properties = { answer = { type = "integer" } }, required = { "answer" } },
                local_tools = { ordinary = {
                    description = "ordinary tool alongside schema reporting",
                    input_schema = { type = "object", properties = {} },
                    handler = function() return "ordinary completed" end,
                } },
            }))
            local first = assert(child:send(ctx, "first schema turn", { when = "idle" }))
            local result = assert(first:wait(ctx))
            assert(result.status == "completed" and #result.output == 1 and result.output[1].answer == 42)
            assert(result.captured.answer == result.output[#result.output].answer)
            local second = assert(child:send(ctx, "second schema turn", { when = "idle" }))
            local next_result = assert(second:wait(ctx))
            assert(next_result.status == "completed" and #next_result.output == 1 and next_result.output[1].answer == 7)
            assert(next_result.captured.answer == next_result.output[#next_result.output].answer)
            assert(assert(first:result(ctx)).output[1].answer == 42)
            assert(child:close(ctx))
            assert(assert(first:result(ctx)).output[1].answer == 42)
        "#,
        );
        let first = fixture.request().await;
        assert!(support::tool_names(&first.tools).contains(&"structured_output".to_owned()));
        assert!(support::tool_names(&first.tools).contains(&"ordinary".to_owned()));
        first
            .reply
            .send(support::canned_tool_use("ordinary", json!({})))
            .unwrap();
        let ordinary = fixture.request().await;
        assert!(ordinary.mentions("ordinary completed"));
        ordinary
            .reply
            .send(support::canned_tool_use(
                "structured_output",
                json!({ "answer": "invalid" }),
            ))
            .unwrap();
        let invalid = fixture.request().await;
        assert!(
            invalid.mentions("Fix the errors"),
            "invalid report history: {:?}",
            invalid.messages
        );
        invalid
            .reply
            .send(support::canned_tool_use(
                "structured_output",
                json!({ "answer": 42 }),
            ))
            .unwrap();
        fixture
            .request()
            .await
            .reply
            .send(support::canned_reply("first complete"))
            .unwrap();
        fixture
            .request()
            .await
            .reply
            .send(support::canned_reply("missing report on second turn"))
            .unwrap();
        let nudged = fixture.request().await;
        assert!(nudged.mentions("You did not call the structured_output tool"));
        nudged
            .reply
            .send(support::canned_tool_use(
                "structured_output",
                json!({ "answer": 7 }),
            ))
            .unwrap();
        fixture
            .request()
            .await
            .reply
            .send(support::canned_reply("second complete"))
            .unwrap();
        fixture.finish().await;
    });
}

#[test_case::test_case(true; "invalid_report")]
#[test_case::test_case(false; "missing_report")]
fn public_output_schema_exhaustion_falls_back_bounded(invalid: bool) {
    smol::block_on(async {
        let fixture = if invalid {
            Fixture::start(
                "pr5_schema_invalid_exhaustion",
                r#"
            local child = assert(makima.agent.spawn(ctx, { inherit_provider = true, silent = true, tools = {},
                output_schema = { type = "object", properties = { answer = { type = "integer" } }, required = { "answer" } },
            }))
            local ticket = assert(child:send(ctx, "never correct report", { when = "idle" }))
            local result = assert(ticket:wait(ctx))
            assert(result.status == "failed" and #result.output == 0 and result.captured == nil)
            assert(result.error.message:find("does not match output_schema", 1, true))
            assert(child:close(ctx))
            assert(assert(ticket:result(ctx)).status == "failed")
        "#,
            )
        } else {
            Fixture::start(
                "pr5_schema_missing",
                r#"
            local child = assert(makima.agent.spawn(ctx, { inherit_provider = true, silent = true,
                output_schema = { type = "object", properties = {}, additionalProperties = false },
            }))
            local result, err = assert(child:send(ctx, "never report", { when = "idle" })):wait(ctx)
            assert(result ~= nil and err == nil)
            assert(result.status == "failed" and #result.output == 0)
            assert(result.error.message:find("without calling structured_output", 1, true))
            assert(child:close(ctx))
        "#,
            )
        };
        for _ in 0..3 {
            let reply = fixture.request().await;
            reply
                .reply
                .send(if invalid {
                    support::canned_tool_use("structured_output", json!({ "answer": "invalid" }))
                } else {
                    support::canned_reply("no structured report")
                })
                .unwrap();
            if invalid {
                let failed_report = fixture.request().await;
                assert!(
                    failed_report.mentions("Fix the errors"),
                    "invalid report tool history: {:?}",
                    failed_report.messages
                );
                failed_report
                    .reply
                    .send(support::canned_reply("invalid report is final"))
                    .unwrap();
            }
        }
        fixture.finish().await;
    });
}

#[test]
fn public_agent_ticket_cancel_stops_gated_request_and_keeps_actor_reusable() {
    smol::block_on(async {
        let fixture = Fixture::start(
            "pr5_ticket_cancel",
            &format!(
                r#"
            local invalid, schema_err = makima.agent.spawn(ctx, {{ inherit_provider = true, tools = {{}}, output_schema = {{ type = "string" }} }})
            assert(invalid == nil and schema_err == {OUTPUT_SCHEMA_NOT_OBJECT:?}, schema_err)
            local collision, collision_err = makima.agent.spawn(ctx, {{ inherit_provider = true,
                tools = {{{{ name = "structured_output", description = "conflict", input_schema = {{ type = "object" }} }}}},
                output_schema = {{ type = "object", properties = {{}} }},
            }})
            assert(collision == nil and collision_err == {STRUCTURED_OUTPUT_CONFLICT:?}, collision_err)
            local local_collision, local_err = makima.agent.spawn(ctx, {{ inherit_provider = true, tools = {{}},
                output_schema = {{ type = "object", properties = {{}} }},
                local_tools = {{ structured_output = {{ description = "conflict", input_schema = {{ type = "object" }}, handler = function() return "never" end }} }},
            }})
            assert(local_collision == nil and local_err == {STRUCTURED_OUTPUT_CONFLICT:?}, local_err)
            local child = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true, tools = {{}}, output_schema = {{ type = "object", properties = {{ answer = {{ type = "integer" }} }}, required = {{ "answer" }} }} }}))
            local cancelled = assert(child:send(ctx, "cancel gated request", {{ when = "idle" }}))
            local checkpoint = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, silent = true, tools = {{}} }}))
            assert(assert(assert(checkpoint:send(ctx, "ready to cancel", {{ when = "idle" }})):wait(ctx)).text == "ready to cancel")
            assert(cancelled:cancel(ctx))
            local result, err = cancelled:wait(ctx)
            assert(err == nil and result.status == "cancelled" and #result.output == 0)
            local retained, retained_err = cancelled:result(ctx)
            assert(retained_err == nil and retained.status == "cancelled")
            assert(retained.cancellation_reason == result.cancellation_reason)
            local next = assert(child:send(ctx, "after cancellation", {{ when = "idle" }}))
            assert(assert(next:wait(ctx)).text == "{SECOND_REPLY}")
            assert(child:close(ctx))
            assert(checkpoint:close(ctx))
        "#
            ),
        );
        let request_a = fixture.request().await;
        let request_b = fixture.request().await;
        let (cancelled, checkpoint) = if request_a.mentions("cancel gated request") {
            (request_a, request_b)
        } else {
            (request_b, request_a)
        };
        checkpoint
            .reply
            .send(support::canned_reply("ready to cancel"))
            .unwrap();
        let next = fixture.request().await;
        assert!(
            cancelled.reply.is_disconnected(),
            "cancelled provider future is still alive"
        );
        assert!(next.mentions("after cancellation"));
        next.reply
            .send(support::canned_tool_use(
                "structured_output",
                json!({ "answer": 7 }),
            ))
            .unwrap();
        fixture
            .request()
            .await
            .reply
            .send(support::canned_reply(SECOND_REPLY))
            .unwrap();
        fixture.finish().await;
    });
}

#[test_case::test_case(false, false; "agent_without_wait")]
#[test_case::test_case(false, true; "agent_with_wait")]
#[test_case::test_case(true, false; "bundled_task_without_wait")]
#[test_case::test_case(true, true; "bundled_task_with_wait")]
fn managed_capacity_one_delivers_child_once_unless_waited(bundled_tasks: bool, wait: bool) {
    smol::block_on(async {
        const TOOL: &str = "managed_capacity_one_delivery";
        let spawn = if bundled_tasks {
            r#"
            local text, err = makima.agent.call_tool(ctx, "task_spawn", {
                description = "automatic delivery", prompt = "report answer", subagent_type = "general",
                output_schema = schema,
            })
            assert(text ~= nil and err == nil, err)
            local task = makima.json.decode(text)
            "#
        } else {
            r#"
            local child = assert(makima.agent.spawn(ctx, {
                inherit_provider = true, tools = {}, output_schema = schema,
            }))
            local ticket = assert(child:send(ctx, "report answer", { when = "idle" }))
            "#
        };
        let checkpoint = if !wait {
            ""
        } else if bundled_tasks {
            r#"
            local text, err = makima.agent.call_tool(ctx, "task_wait", {
                task_id = task.task_id, turn_id = task.turn_id,
            })
            assert(text ~= nil and err == nil, err)
            local result = makima.json.decode(text)
            assert(result.status == "done" and result.result.captured.answer == 42)
            local again = assert(makima.agent.call_tool(ctx, "task_wait", {
                task_id = task.task_id, turn_id = task.turn_id,
            }))
            assert(makima.json.decode(again).result.captured.answer == 42)
            "#
        } else {
            r#"
            local result = assert(ticket:wait(ctx))
            assert(result.captured.answer == 42 and result.output[1].answer == 42)
            assert(assert(ticket:wait(ctx)).captured.answer == 42)
            assert(assert(ticket:result(ctx)).captured.answer == 42)
            "#
        };
        let fixture = Fixture::start_with_options(
            TOOL,
            FixtureOptions {
                bundled_tasks,
                ..FixtureOptions::one_permit()
            },
            &format!(
                r#"
                local schema = {{ type = "object", properties = {{ answer = {{ type = "integer" }} }}, required = {{ "answer" }} }}
                {spawn}
                {checkpoint}
                "#
            ),
        );
        let root = fixture.manager.root().unwrap().actor().unwrap();
        let events = root.subscribe_events();
        let request = bounded_at("capacity-one child request", fixture.requests.recv_async())
            .await
            .unwrap();
        if bundled_tasks {
            assert!(request.system.contains(BUNDLED_TASK_INSTRUCTIONS));
        }
        if wait {
            assert!(fixture.root_ticket.peek().is_none());
            assert!(fixture.completed.is_empty());
        } else {
            bounded_at("nonwaiting spawn settlement", fixture.root_ticket.wait()).await;
        }
        let child = fixture
            .manager
            .snapshot()
            .into_iter()
            .find(|node| node.parent_id.is_some())
            .unwrap();
        assert!(fixture.observations.is_empty());
        assert!(support::tool_names(&request.tools).contains(&"structured_output".to_owned()));
        request
            .reply
            .send(support::canned_tool_use(
                "structured_output",
                json!({ "answer": 42 }),
            ))
            .unwrap();
        let final_request = bounded_at(
            "structured child continuation",
            fixture.requests.recv_async(),
        )
        .await
        .unwrap();
        assert!(fixture.observations.is_empty());
        final_request
            .reply
            .send(support::canned_reply(FIRST_REPLY))
            .unwrap();
        if wait {
            bounded_at("waiting root settlement", fixture.root_ticket.wait()).await;
            let statuses = bounded_at("waited delivery withdrawal", async {
                let mut statuses = Vec::new();
                while !statuses.contains(&DeliveryStatus::Discarded(
                    TurnCancellationReason::Withdrawn,
                )) {
                    if let ActorEvent::Delivery(event) = events.recv_async().await.unwrap() {
                        statuses.push(event.status);
                    }
                }
                statuses
            })
            .await;
            assert!(matches!(
                statuses[..],
                [
                    DeliveryStatus::Accepted,
                    DeliveryStatus::Discarded(TurnCancellationReason::Withdrawn)
                ]
            ));
            assert!(fixture.observations.is_empty());
            fixture.finish().await;
            return;
        }
        let (parent_turn_id, provenance, messages) = bounded_at(
            "parent lifecycle observation execution",
            fixture.observations.recv_async(),
        )
        .await
        .unwrap();
        assert!(fixture.root_ticket.peek().is_some());
        let lifecycle = bounded_at("parent delivery settlement", async {
            let mut lifecycle = Vec::new();
            loop {
                let event = events.recv_async().await.unwrap();
                let idle = matches!(event, ActorEvent::Idle { .. });
                lifecycle.push(event);
                if idle && lifecycle.iter().any(|event| matches!(event,
                    ActorEvent::Delivery(event) if matches!(event.status, DeliveryStatus::Executed { .. })
                )) {
                    return lifecycle;
                }
            }
        }).await;
        let deliveries: Vec<_> = lifecycle
            .iter()
            .filter_map(|event| match event {
                ActorEvent::Delivery(event) => Some(event),
                _ => None,
            })
            .collect();
        assert_eq!(
            deliveries
                .iter()
                .map(|event| event.status.clone())
                .collect::<Vec<_>>(),
            vec![
                DeliveryStatus::Accepted,
                DeliveryStatus::Executed { parent_turn_id },
            ]
        );
        let envelope = &deliveries[0].delivery;
        assert_eq!(envelope.result.outcome.agent_id(), child.agent_id);
        assert!(matches!(
            envelope.result.outcome,
            TurnOutcome::Completed { .. }
        ));
        assert_eq!(envelope.result.text, FIRST_REPLY);
        assert_eq!(envelope.result.output, vec![json!({ "answer": 42 })]);
        assert_eq!(envelope.result.provenance.origin, TurnOrigin::Plugin);
        assert_eq!(
            envelope.result.provenance.source_agent,
            Some(root.agent_id())
        );
        assert_eq!(
            envelope.result.provenance.source_turn,
            Some(fixture.root_ticket.turn_id())
        );
        assert!(envelope.result.provenance.plugin.is_some());
        assert!(envelope.result.provenance.plugin_generation.is_some());
        assert_eq!(provenance.origin, TurnOrigin::Internal);
        assert_eq!(provenance.source_agent, None);
        assert_eq!(provenance.source_turn, None);
        assert_eq!(messages.len(), 1);
        assert!(messages[0].is_observation());
        assert_eq!(
            messages[0].observation_source,
            Some(ObservationSource::ChildResult {
                agent_id: child.agent_id.to_string(),
                turn_id: envelope.result.outcome.turn_id().to_string(),
            })
        );
        let starts: Vec<_> = lifecycle
            .iter()
            .filter_map(|event| match event {
                ActorEvent::Start { turn_id, .. } if *turn_id != fixture.root_ticket.turn_id() => {
                    Some(*turn_id)
                }
                _ => None,
            })
            .collect();
        assert_eq!(starts, vec![parent_turn_id]);
        assert_ne!(parent_turn_id, fixture.root_ticket.turn_id());
        let continuation = root.turn_ticket(parent_turn_id).unwrap();
        let continuation_result =
            bounded_at("root continuation result", continuation.wait_result()).await;
        let original_result = fixture.root_ticket.wait_result().await;
        assert_eq!(continuation_result.outcome.turn_id(), parent_turn_id);
        assert_eq!(
            original_result.outcome.turn_id(),
            fixture.root_ticket.turn_id()
        );
        assert!(matches!(
            continuation_result.outcome,
            TurnOutcome::Completed { .. }
        ));
        assert!(matches!(
            original_result.outcome,
            TurnOutcome::Completed { .. }
        ));
        assert_eq!(
            fixture.root_ticket.wait_result().await.outcome,
            original_result.outcome
        );
        let continuation_ends: Vec<_> = lifecycle
            .iter()
            .filter_map(|event| match event {
                ActorEvent::End { result, .. } if result.outcome.turn_id() == parent_turn_id => {
                    Some(result.outcome.clone())
                }
                _ => None,
            })
            .collect();
        assert_eq!(continuation_ends, [continuation_result.outcome]);
        assert!(fixture.observations.is_empty());
        assert!(fixture.requests.is_empty());
        fixture.finish().await;
    });
}

#[test]
fn public_agent_ticket_surfaces_captured_local_tool_output() {
    smol::block_on(async {
        let fixture = Fixture::start(
            "pr5_captured_output",
            &format!(
                r#"
            local child = assert(makima.agent.spawn(ctx, {{
                inherit_provider = true, silent = true, tools = {{}},
                local_tools = {{
                    {CAPTURE_TOOL} = {{
                        description = "commit a structured result",
                        input_schema = {{ type = "object", properties = {{ answer = {{ type = "integer" }} }}, required = {{ "answer" }} }},
                        capture_input = true,
                        handler = function(input)
                            assert(input.answer == 42)
                            return "committed"
                        end,
                    }},
                }},
            }}))
            local ticket = assert(child:send(ctx, "capture a structured answer", {{ when = "idle" }}))
            local result = assert(ticket:wait(ctx))
            assert(result.text == "{CAPTURE_REPLY}")
            assert(result.captured.answer == 42)
            assert(assert(ticket:result(ctx)).captured.answer == 42)
            assert(child:close(ctx))
        "#
            ),
        );
        let first = fixture.request().await;
        assert_eq!(support::tool_names(&first.tools), [CAPTURE_TOOL]);
        assert_eq!(
            first.tools[0]["input_schema"]["required"],
            json!(["answer"])
        );
        first
            .reply
            .send(support::canned_tool_use(
                CAPTURE_TOOL,
                json!({ "answer": 42 }),
            ))
            .unwrap();
        let second = fixture.request().await;
        assert!(
            second.mentions("committed"),
            "capture tool response history: {:?}",
            second.messages
        );
        second
            .reply
            .send(support::canned_reply(CAPTURE_REPLY))
            .unwrap();
        fixture.finish().await;
    });
}

async fn collect_deliveries(
    events: &flume::Receiver<ActorEvent>,
    statuses: &mut Vec<(String, DeliveryStatus)>,
    done: impl Fn(&[(String, DeliveryStatus)]) -> bool,
    operation: &str,
) {
    bounded_at(operation, async {
        while !done(statuses) {
            if let ActorEvent::Delivery(event) = events.recv_async().await.unwrap() {
                statuses.push((event.delivery.result.text.clone(), event.status));
            }
        }
    })
    .await
}

fn statuses_for(statuses: &[(String, DeliveryStatus)], text: &str) -> Vec<DeliveryStatus> {
    statuses
        .iter()
        .filter(|(delivered, _)| delivered == text)
        .map(|(_, status)| status.clone())
        .collect()
}

fn settled_deliveries(statuses: &[(String, DeliveryStatus)]) -> usize {
    statuses
        .iter()
        .filter(|(_, status)| !matches!(status, DeliveryStatus::Accepted))
        .count()
}

fn is_withdrawn(statuses: &[DeliveryStatus]) -> bool {
    matches!(
        statuses,
        [
            DeliveryStatus::Accepted,
            DeliveryStatus::Discarded(TurnCancellationReason::Withdrawn)
        ]
    )
}

#[test_case::test_case(false ; "result_read_keeps_delivery")]
#[test_case::test_case(true ; "settled_wait_withdraws_delivery")]
fn settled_turn_withdraws_delivery_only_when_waited(wait_settled: bool) {
    smol::block_on(async {
        const FIRST_PROMPT: &str = "settle first child";
        const SECOND_PROMPT: &str = "settle second child";
        let fixture = Fixture::start(
            "pr5_settled_delivery",
            &format!(
                r#"
            local spawn = {{ inherit_provider = true, tools = {{}} }}
            local first = assert(assert(makima.agent.spawn(ctx, spawn)):send(ctx, {FIRST_PROMPT:?}, {{ when = "idle" }}))
            local second = assert(assert(makima.agent.spawn(ctx, spawn)):send(ctx, {SECOND_PROMPT:?}, {{ when = "idle" }}))
            assert(assert(second:wait(ctx)).text == {SECOND_REPLY:?})
            assert(assert(first:result(ctx)).text == {FIRST_REPLY:?})
            if {wait_settled} then
                assert(assert(first:wait(ctx)).text == {FIRST_REPLY:?})
            end
        "#
            ),
        );
        let root = fixture.manager.root().unwrap().actor().unwrap();
        let events = root.subscribe_events();
        let request_a = fixture.request().await;
        let request_b = fixture.request().await;
        let (first, second) = if request_a.mentions(FIRST_PROMPT) {
            (request_a, request_b)
        } else {
            (request_b, request_a)
        };
        first
            .reply
            .send(support::canned_reply(FIRST_REPLY))
            .unwrap();
        let mut statuses = Vec::new();
        collect_deliveries(
            &events,
            &mut statuses,
            |statuses| !statuses_for(statuses, FIRST_REPLY).is_empty(),
            "first child delivery acceptance",
        )
        .await;
        assert_eq!(
            statuses_for(&statuses, FIRST_REPLY),
            vec![DeliveryStatus::Accepted]
        );
        assert_eq!(
            root.latest_ticket().unwrap().turn_id(),
            fixture.root_ticket.turn_id()
        );
        assert!(fixture.observations.is_empty());
        second
            .reply
            .send(support::canned_reply(SECOND_REPLY))
            .unwrap();
        collect_deliveries(
            &events,
            &mut statuses,
            |statuses| settled_deliveries(statuses) == 2,
            "child delivery settlement",
        )
        .await;
        assert!(is_withdrawn(&statuses_for(&statuses, SECOND_REPLY)));
        let first_statuses = statuses_for(&statuses, FIRST_REPLY);
        if wait_settled {
            assert!(is_withdrawn(&first_statuses), "{first_statuses:?}");
            assert!(fixture.observations.is_empty());
        } else {
            let (parent_turn_id, _, _) = bounded_at(
                "first delivery execution",
                fixture.observations.recv_async(),
            )
            .await
            .unwrap();
            assert_eq!(
                first_statuses,
                vec![
                    DeliveryStatus::Accepted,
                    DeliveryStatus::Executed { parent_turn_id },
                ]
            );
        }
        fixture.finish().await;
    });
}

#[test]
fn trusted_command_wait_keeps_child_delivery() {
    smol::block_on(async {
        const PLUGIN: &str = "pr5_trusted_wait";
        const COMMAND: &str = "/pr5_trusted_wait";
        let fixture = Fixture::start("pr5_trusted_wait_root", "");
        assert_eq!(
            bounded_at(
                "integration channel receive",
                fixture.completed.recv_async()
            )
            .await
            .unwrap(),
            Ok(())
        );
        bounded_at("root turn settlement", fixture.root_ticket.wait()).await;
        let root = fixture.manager.root().unwrap();
        let events = root.actor().unwrap().subscribe_events();
        let (template, _events, _cancel) = support::ctx_with_canned_provider();
        let handle = fixture._host.event_handle();
        handle.install_orchestration_services(Arc::new(RegisteredOrchestrationTargets::new(vec![
            TrustedTarget {
                target: root,
                template,
            },
        ])));
        fixture
            ._host
            .load_source(
                PLUGIN,
                &format!(
                    r#"
            makima.api.register_command({{
                name = "{COMMAND}", tui_only = false,
                handler = function(_, ctx)
                    local child = assert(makima.agent.spawn(ctx, {{ inherit_provider = true, tools = {{}} }}))
                    local ticket = assert(child:send(ctx, "trusted", {{ when = "idle" }}))
                    assert(assert(ticket:wait(ctx)).text == {FIRST_REPLY:?})
                end,
            }})
        "#
                ),
            )
            .unwrap();
        let command = run_command(&fixture._host.command_registry(), COMMAND, 0, None);
        bounded_at("trusted child request", fixture.requests.recv_async())
            .await
            .unwrap()
            .reply
            .send(support::canned_reply(FIRST_REPLY))
            .unwrap();
        assert_eq!(
            bounded_at("trusted command wait", command.recv_async())
                .await
                .unwrap(),
            Ok(())
        );
        let (parent_turn_id, _, _) = bounded_at(
            "trusted delivery execution",
            fixture.observations.recv_async(),
        )
        .await
        .unwrap();
        let mut statuses = Vec::new();
        collect_deliveries(
            &events,
            &mut statuses,
            |statuses| settled_deliveries(statuses) == 1,
            "trusted delivery settlement",
        )
        .await;
        assert_eq!(
            statuses_for(&statuses, FIRST_REPLY),
            vec![
                DeliveryStatus::Accepted,
                DeliveryStatus::Executed { parent_turn_id },
            ]
        );
        shutdown_manager(&fixture.manager).await;
    });
}

/// A ticket a strategy resolves with `turn` or `latest_turn`, on a host that
/// never sent a turn from Lua, still raises `{ kind = "cancelled" }` from
/// every method once its compaction ctx is invalidated.
#[test]
fn retained_ticket_raises_cancelled_on_fresh_host() {
    smol::block_on(async {
        let fixture = Fixture::start_with_options(
            "pr_retained_ticket",
            FixtureOptions {
                plugin_source: r#"
                    pr_go_gate = makima.async.semaphore(1)
                    pr_ready_gate = makima.async.semaphore(1)
                    makima.compaction.register("pr_retained", function(agent, ctx)
                        local latest = assert(agent:latest_turn(ctx))
                        local exact = assert(agent:turn(ctx, latest:id()))
                        pr_ready:release()
                        pr_go_gate:acquire():release()
                        local failures = {}
                        for _, case in ipairs({
                            { "latest wait", function() return latest:wait(ctx) end },
                            { "latest result", function() return latest:result(ctx) end },
                            { "exact wait", function() return exact:wait(ctx) end },
                            { "exact cancel", function() return exact:cancel(ctx) end },
                        }) do
                            local ok, err = pcall(case[2])
                            if ok or type(err) ~= "table" or err.kind ~= "cancelled" then
                                failures[#failures + 1] = case[1] .. ": " .. tostring(err)
                            end
                        end
                        pr_failures = table.concat(failures, "; ")
                    end)
                    makima.api.register_command({
                        name = "/pr_compact", tui_only = false,
                        handler = function(_, ctx)
                            pr_go = pr_go_gate:acquire()
                            pr_ready = pr_ready_gate:acquire()
                            local child = assert(makima.agent.get(ctx, pr_child))
                            local result = assert(assert(child:compact(ctx)):wait(ctx))
                            assert(result.status == "cancelled", result.status)
                            assert(pr_failures == "", pr_failures)
                            assert(child:close(ctx))
                        end,
                    })
                    makima.api.register_command({
                        name = "/pr_wait_ready", tui_only = false,
                        handler = function() pr_ready_gate:acquire():release() end,
                    })
                    makima.api.register_command({
                        name = "/pr_go", tui_only = false,
                        handler = function() pr_go:release() end,
                    })
                "#
                .into(),
                ..Default::default()
            },
            r#"pr_child = assert(makima.agent.spawn(ctx, {
                inherit_provider = true, silent = true, tools = {}, compaction = "pr_retained",
            })):id()"#,
        );
        root_settled(&fixture).await;
        let child = fixture
            .manager
            .snapshot()
            .into_iter()
            .find(|node| node.parent_id.is_some())
            .unwrap()
            .agent_id;
        let first = fixture
            .manager
            .actor(child)
            .unwrap()
            .submit(
                AgentInput::new("first prompt".into(), Vec::new()),
                None,
                String::new(),
                SubmitWhen::Queue.into(),
            )
            .unwrap();
        fixture
            .request()
            .await
            .reply
            .send(support::canned_reply(FIRST_REPLY))
            .unwrap();
        bounded_at("first turn", first.wait()).await;
        let (invocations, captured) = flume::unbounded();
        fixture.registry.set_compaction_strategy(CaptureInvocation {
            inner: fixture.registry.compaction_strategy().unwrap(),
            invocations,
        });
        let registry = fixture._host.command_registry();
        let compact = run_command(&registry, "/pr_compact", 0, None);
        let invocation = bounded_at("captured invocation", captured.recv_async())
            .await
            .unwrap();
        let ready = run_command(&registry, "/pr_wait_ready", 0, None);
        command_result(&fixture, &ready).await;
        invocation.invalidate_for_test();
        let go = run_command(&registry, "/pr_go", 0, None);
        command_result(&fixture, &go).await;
        command_result(&fixture, &compact).await;
        shutdown_manager(&fixture.manager).await;
    });
}

const OUTPUT_SCHEMA_NOT_OBJECT: &str = AgentApiError::OutputSchemaNotObject.message();

const STRUCTURED_OUTPUT_CONFLICT: &str = AgentApiError::StructuredOutputConflict.message();

const TURN_WAIT_TIMEOUT: &str = AgentApiError::TurnWaitTimeout.message();
