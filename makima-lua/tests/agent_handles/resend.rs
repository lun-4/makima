use super::*;
use makima_agent::cancel::CancelTrigger;
use makima_agent::{ActorError, AgentActorHandle, Envelope, TurnTicket};
use makima_config::PluginsConfig;

const PLUGIN: &str = "resend";
const RESEND: &str = "/resend";
const SWITCH: &str = "/switch";
const RESEND_TURN: &str = "/resend_turn";
const PROMPT: &str = "prompt whose request goes out again";
const LATER_PROMPT: &str = "later prompt";
const REQUEST_TOKENS: u32 = 100;

/// A root that runs a real agent, with the bundled plugin, `/switch` that
/// changes its model and both model options, and `/resend_turn` that names
/// the turn itself.
struct ResendFixture {
    host: PluginHost,
    manager: AgentManagerHandle,
    actor: AgentActorHandle,
    target: TrustedTarget,
    requests: flume::Receiver<CapturedRequest>,
    _events: flume::Receiver<Envelope>,
    _cancel: CancelTrigger,
}

impl ResendFixture {
    async fn start() -> Self {
        let registry = Arc::new(ToolRegistry::new());
        let (requests_tx, requests) = flume::unbounded();
        let provider = Arc::new(ScriptedProvider {
            requests: requests_tx,
        });
        let (mut context, events, cancel) = support::ctx_with_provider(Arc::clone(&provider));
        context.registry = Arc::clone(&registry);
        let mut host = spawn_host(
            BUNDLE,
            registry,
            Arc::new(InMemoryFs::new()),
            None,
            Some(Arc::new(move |model| Ok((model, provider.clone())))),
        );
        host.load_builtins(&PluginsConfig {
            enabled: true,
            names: vec![PLUGIN.into()],
            opts: Default::default(),
        })
        .unwrap();
        host.load_source(
            "resend_probe",
            &format!(
                r#"
                makima.api.register_command({{
                    name = "{SWITCH}", tui_only = false,
                    handler = function(_, ctx)
                        assert(assert(ctx:agent()):set_model(ctx, {{ {fast_model}, thinking = "low", fast = true }}))
                    end,
                }})
                makima.api.register_command({{
                    name = "{RESEND_TURN}", tui_only = false,
                    arguments = {{ {{ name = "turn", type = "string" }} }},
                    handler = function(opts, ctx)
                        assert(assert(ctx:agent()):resend(ctx, opts.values.turn))
                    end,
                }})
                "#,
                fast_model = support::lua_model(FAST_MODEL)
            ),
        )
        .unwrap();
        let config = support::effective_config(&context)
            .with_context(AgentContextSnapshot::new(context.cwd.clone()));
        let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
        let root = manager
            .create_root_with_config(
                Some(config),
                vec![
                    Message::user(SEED.into()),
                    support::canned_reply(FIRST_REPLY).message,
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
        let actor = root.actor().unwrap();
        let target = TrustedTarget {
            target: root,
            template: context,
        };
        host.event_handle().install_orchestration_services(Arc::new(
            RegisteredOrchestrationTargets::new(vec![target.clone()]),
        ));
        host.wait_for_worker_barrier_for_test();
        Self {
            host,
            manager,
            actor,
            target,
            requests,
            _events: events,
            _cancel: cancel,
        }
    }

    async fn run(&self, command: &str) -> Result<(), String> {
        let registry = self.host.command_registry();
        let finished = run_command(&registry, command, 0, Some(self.target.clone()));
        bounded_at(command, finished.recv_async()).await.unwrap()
    }

    fn submit(&self, prompt: &str) -> TurnTicket {
        self.actor
            .submit(
                AgentInput::new(prompt.into(), Vec::new()),
                None,
                String::new(),
                SubmitWhen::Queue.into(),
            )
            .unwrap()
    }

    async fn request(&self) -> CapturedRequest {
        bounded_at("provider request", self.requests.recv_async())
            .await
            .unwrap()
    }

    /// Answers {request} and waits until the agent is idle again.
    async fn answer(&self, request: CapturedRequest, text: &str) {
        let turn = self.actor.latest_ticket().unwrap();
        request
            .reply
            .send(StreamResponse {
                usage: usage(REQUEST_TOKENS),
                ..support::canned_reply(text)
            })
            .unwrap();
        let outcome = bounded_at("answered turn", turn.wait()).await;
        assert!(
            matches!(outcome, TurnOutcome::Completed { .. }),
            "{outcome:?}"
        );
    }
}

/// `/resend` sends the request of the last turn again as it was: no message
/// comes on top, and nothing of what followed it, an answer or the marker of
/// a cancel, is left. Only what the agent's configuration decides differs,
/// besides the system prompt, which the agent keeps.
#[test_case::test_case(false; "after_a_completed_turn")]
#[test_case::test_case(true; "after_a_cancelled_turn")]
fn resend_repeats_the_last_request_under_the_current_configuration(cancelled: bool) {
    smol::block_on(async {
        let fixture = ResendFixture::start().await;
        let turn = fixture.submit(PROMPT);
        let last = fixture.request().await;
        let (messages, tools) = (last.messages.clone(), last.tools.clone());
        let system = last.system.clone();
        assert_eq!(last.options, ModelSettings::default());
        if cancelled {
            fixture.actor.cancel_existing();
            bounded_at("cancelled turn", turn.wait()).await;
        } else {
            fixture.answer(last, SECOND_REPLY).await;
        }
        assert!(fixture.actor.full_history(false).len() > messages.len());

        assert_eq!(fixture.run(SWITCH).await, Ok(()));
        assert_eq!(fixture.run(RESEND).await, Ok(()));
        let resent = fixture.request().await;
        assert_eq!(resent.messages, messages);
        assert_eq!(resent.tools, tools);
        assert_eq!(resent.model, FAST_MODEL);
        assert_eq!(
            resent.options,
            ModelSettings {
                thinking: ThinkingConfig::Effort(Effort::Low),
                fast: true,
            }
        );
        // The system prompt stays as first sent. A resend repeats the request
        // with nothing on top, so the note that names the model of the same
        // provider waits for the next request.
        assert_eq!(resent.system, system);

        fixture.answer(resent, FINAL_REPLY).await;
        let history = fixture.actor.full_history(false);
        let (repeated, answer) = history.split_at(messages.len());
        assert_eq!(repeated, messages);
        assert_eq!(answer, [support::canned_reply(FINAL_REPLY).message]);
        let answered = if cancelled { 1 } else { 2 };
        assert_eq!(
            fixture.actor.snapshot().cumulative_usage.input,
            answered * REQUEST_TOKENS
        );
        shutdown_manager(&fixture.manager).await;
    });
}

/// Only an idle agent sends a request again, and only its last one.
#[test]
fn resend_refuses_a_busy_agent_and_an_older_turn() {
    smol::block_on(async {
        let fixture = ResendFixture::start().await;
        let first = fixture.submit(PROMPT);
        let resend_first = format!("{RESEND_TURN} {}", first.turn_id());
        let request = fixture.request().await;
        let error = fixture.run(&resend_first).await.unwrap_err();
        assert!(
            error.contains(AgentApiError::AgentBusy.message()),
            "{error}"
        );
        fixture.answer(request, SECOND_REPLY).await;

        fixture.submit(LATER_PROMPT);
        let request = fixture.request().await;
        fixture.answer(request, FINAL_REPLY).await;
        let error = fixture.run(&resend_first).await.unwrap_err();
        assert!(
            error.contains(&ActorError::RequestGone.to_string()),
            "{error}"
        );
        assert!(fixture.requests.is_empty());
        shutdown_manager(&fixture.manager).await;
    });
}
