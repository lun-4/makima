use super::*;
use crate::support::BUNDLE;
use makima_agent::test_util::TINY_PNG;
use makima_agent::{AgentEvent, Envelope, TurnTicket, UNAVAILABLE_RESULT};
use makima_commands::{CommandAttachment, CommandError, CommandFuture};
use makima_lua::test_support::{PluginHostTestExt, background_reply};
use makima_providers::{ConversationEnd, ImageMediaType, ImageSource, StopReason};
use test_case::test_case;

const PROMPT: &str = "fix the build";
const QUESTION: &str = "why does it fail?";
const ANSWER: &str = "a missing import";
const REMINDER_TAG: &str = "<system-reminder>";
const GATED_TOOL: &str = "btw_gated";
const GATED_RESULT: &str = "the gate is open";
const TOOLS_UNAVAILABLE: &str = "Tools are unavailable for side questions. Answer directly.";
const TOOLS_REJECTED: &str = "the model kept calling tools, which side questions cannot use";
const NO_ANSWER: &str = "the model gave no answer";
const PROVIDER_FAILURE: &str = "the provider is down";
const FIRST_CALL: &str = "call-1";
const SECOND_CALL: &str = "call-2";
const ASK: &str = "/btw why does it fail?";

/// A tool that runs until `/gate open`.
const GATE_LUA: &str = r#"
    local gate = makima.async.semaphore(1)
    local hold
    makima.api.register_tool({
        name = "btw_gated", description = "Waits for the gate",
        schema = { type = "object", properties = {} },
        handler = function()
            gate:acquire():release()
            return "the gate is open"
        end,
    })
    makima.api.register_command({
        name = "gate", tui_only = false, arguments = { raw = true },
        handler = function(opts)
            if opts.args == "open" then
                hold:release()
            else
                hold = gate:acquire()
            end
        end,
    })
"#;

type Reply = CommandFuture<Result<Option<Arc<str>>, CommandError>>;

/// Marks each request as delivered, and records the conversations that end.
struct RecordedEnds {
    scripted: ScriptedProvider,
    ended: flume::Sender<(Arc<str>, ConversationEnd)>,
}

impl Provider for RecordedEnds {
    fn stream_message<'a>(
        &'a self,
        model: &'a Model,
        messages: &'a [Message],
        system: &'a str,
        tools: &'a Value,
        events: &'a flume::Sender<ProviderEvent>,
        options: ModelSettings,
        session: Option<&'a SessionRef>,
        invocation: &'a Invocation,
        delivery: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
        delivery.mark();
        self.scripted.stream_message(
            model, messages, system, tools, events, options, session, invocation, delivery,
        )
    }

    fn end_conversation(&self, id: &str, reason: ConversationEnd) -> BoxFuture<'_, ()> {
        let _ = self.ended.send((id.into(), reason));
        Box::pin(async {})
    }
}

/// A root on the real agent loop with a scripted provider, the bundled `/btw`
/// and a shut gate. One temporary agent may live at a time, and a running turn
/// takes the only permit.
struct Session {
    host: PluginHost,
    manager: AgentManagerHandle,
    root: makima_agent::AgentRef,
    target: TrustedTarget,
    requests: flume::Receiver<CapturedRequest>,
    events: flume::Receiver<Envelope>,
    ended: flume::Receiver<(Arc<str>, ConversationEnd)>,
    _cancel: makima_agent::CancelTrigger,
}

impl Session {
    async fn open() -> Self {
        let registry = Arc::new(ToolRegistry::new());
        let mut host = PluginHost::new(BUNDLE, registry.clone()).unwrap();
        host.load_builtin("btw");
        host.load_source("gate", GATE_LUA).unwrap();
        let (requests_tx, requests) = flume::unbounded();
        let (ended_tx, ended) = flume::unbounded();
        let (mut context, events, cancel) = support::ctx_with_provider(Arc::new(RecordedEnds {
            scripted: ScriptedProvider {
                requests: requests_tx,
            },
            ended: ended_tx,
        }));
        context.registry = registry;
        let config = support::effective_config(&context)
            .with_context(AgentContextSnapshot::new(context.cwd.clone()));
        let manager = AgentManagerHandle::new(AgentLimits {
            max_active_agents: 1,
            max_concurrent_agent_turns: 1,
            ..Default::default()
        })
        .unwrap();
        let root = manager
            .create_root_with_config(Some(config), Vec::new(), None, |_| {
                Ok::<_, String>(
                    Box::new(AttachmentBackend(context.clone())) as Box<dyn ActorBackend>
                )
            })
            .await
            .unwrap();
        let target = support::install_root(&host, root.clone(), context);
        let session = Self {
            host,
            manager,
            root,
            target,
            requests,
            events,
            ended,
            _cancel: cancel,
        };
        session.gate("shut").await;
        session
    }

    async fn gate(&self, position: &str) {
        let command = run_command(
            &self.host.command_registry(),
            &format!("/gate {position}"),
            0,
            None,
        );
        assert_eq!(
            bounded_at("gate", command.recv_async()).await.unwrap(),
            Ok(())
        );
    }

    fn send(&self, prompt: &str) -> TurnTicket {
        self.root
            .actor()
            .unwrap()
            .submit(
                AgentInput::new(prompt.into(), Vec::new()),
                None,
                String::new(),
                SubmitWhen::Queue.into(),
            )
            .unwrap()
    }

    async fn request(&self, stage: &str) -> CapturedRequest {
        bounded_at(stage, self.requests.recv_async()).await.unwrap()
    }

    async fn tool_started(&self) {
        bounded_at("tool start", async {
            loop {
                if let AgentEvent::ToolStart(start) = self.events.recv_async().await.unwrap().event
                    && start.tool.as_ref() == GATED_TOOL
                {
                    return;
                }
            }
        })
        .await
    }

    async fn ask(&self, attachments: &[CommandAttachment]) -> Reply {
        background_reply(
            &self.host.command_registry(),
            ASK,
            Arc::from(attachments),
            self.target.clone(),
        )
        .await
        .unwrap()
    }

    fn messages(&self) -> Vec<Message> {
        self.root
            .actor()
            .unwrap()
            .history_view(true)
            .messages
            .to_vec()
    }
}

async fn answer(
    reply: smol::Task<Result<Option<Arc<str>>, CommandError>>,
) -> Result<String, String> {
    match bounded_at("btw reply", reply).await {
        Ok(text) => Ok(text.unwrap().to_string()),
        Err(CommandError::Producer(message)) => Err(message.to_string()),
        Err(error) => panic!("{error}"),
    }
}

fn tool_calls(ids: &[&str]) -> StreamResponse {
    let mut reply = support::canned_tool_use(GATED_TOOL, json!({}));
    reply.message.content = ids
        .iter()
        .map(|id| ContentBlock::tool_use(*id, GATED_TOOL, json!({})))
        .collect();
    reply
}

fn tool_results(ids: &[&str], text: &str, is_error: bool) -> Message {
    Message {
        role: Role::User,
        content: ids
            .iter()
            .map(|id| ContentBlock::ToolResult {
                tool_use_id: (*id).into(),
                content: text.into(),
                is_error,
            })
            .collect(),
        ..Default::default()
    }
}

/// The question goes out behind all the conversation holds, the running
/// turn's open call closed on the copy only, with the same system prompt,
/// tools and settings. The turn then goes on as if nobody had asked, and the
/// question's tokens are the session's but not the turn's.
#[test]
fn btw_answers_during_a_running_turn() {
    const TURN_TOKENS: u32 = 100;
    const BTW_TOKENS: u32 = 7;
    smol::block_on(async {
        let session = Session::open().await;
        let turn = session.send(PROMPT);
        let first = session.request("turn request").await;
        let call = StreamResponse {
            usage: usage(TURN_TOKENS),
            ..tool_calls(&[FIRST_CALL])
        };
        let called = call.message.clone();
        first.reply.send(call).unwrap();
        session.tool_started().await;
        let before = session.messages();

        let reply = smol::spawn(
            session
                .ask(&[CommandAttachment {
                    media_type: Arc::from("image/png"),
                    data: Arc::from(TINY_PNG),
                }])
                .await,
        );
        let btw = session.request("btw request").await;
        assert_eq!(btw.tools, first.tools);
        assert_eq!(btw.system, first.system);
        assert_eq!(btw.model, first.model);
        assert_eq!(btw.options, first.options);
        assert_eq!(btw.purpose, InvocationPurpose::Temporary);
        assert_ne!(btw.conversation_id, first.conversation_id);
        assert_eq!(
            btw.previous,
            Some(ConversationLink {
                id: first.conversation_id.clone(),
                relation: ConversationRelation::Branches,
                shared: first.messages.len(),
                cancelled: false,
            })
        );
        let (question, conversation) = btw.messages.split_last().unwrap();
        let unavailable = Message {
            display_text: Some(String::new()),
            ..tool_results(&[FIRST_CALL], UNAVAILABLE_RESULT, true)
        };
        assert_eq!(
            conversation,
            [first.messages.clone(), vec![called.clone(), unavailable]].concat()
        );
        assert_eq!(question.role, Role::User);
        let [ContentBlock::Image { source }, ContentBlock::Text { text }] =
            question.content.as_slice()
        else {
            panic!("expected the image and the question: {question:?}");
        };
        assert_eq!(
            *source,
            ImageSource::new(ImageMediaType::Png, Arc::from(TINY_PNG))
        );
        assert!(text.starts_with(REMINDER_TAG) && text.ends_with(QUESTION));
        btw.reply
            .send(StreamResponse {
                usage: usage(BTW_TOKENS),
                ..support::canned_reply(ANSWER)
            })
            .unwrap();
        assert_eq!(answer(reply).await, Ok(ANSWER.into()));
        assert_eq!(session.messages(), before);

        session.gate("open").await;
        let next = session.request("request after the tool").await;
        assert_eq!(
            next.messages,
            [
                first.messages,
                vec![called, tool_results(&[FIRST_CALL], GATED_RESULT, false)],
            ]
            .concat()
        );
        next.reply
            .send(StreamResponse {
                usage: usage(TURN_TOKENS),
                ..support::canned_reply(FINAL_REPLY)
            })
            .unwrap();
        let outcome = bounded_at("turn", turn.wait()).await;
        assert!(matches!(outcome, TurnOutcome::Completed { .. }));
        assert_eq!(outcome.usage(), usage(2 * TURN_TOKENS));
        let spent = usage(2 * TURN_TOKENS + BTW_TOKENS);
        assert_eq!(session.manager.journal().usage().tokens, spent);
        assert_eq!(
            session.root.actor().unwrap().snapshot().cumulative_usage,
            spent
        );
        shutdown_manager(&session.manager).await;
    });
}

/// No call runs: every one of a reply gets the refusal, which counts once
/// however many calls the reply holds.
#[test_case(2, Ok(ANSWER); "answers after two rejected replies")]
#[test_case(3, Err(TOOLS_REJECTED); "gives up at the third reply with calls")]
fn btw_rejects_tool_calls(replies_with_calls: usize, expected: Result<&str, &str>) {
    let calls: Vec<_> = (0..replies_with_calls)
        .map(|reply| [FIRST_CALL, SECOND_CALL].map(|call| format!("{call}-of-{reply}")))
        .collect();
    fn ids(calls: &[String; 2]) -> [&str; 2] {
        calls.each_ref().map(String::as_str)
    }
    smol::block_on(async {
        let session = Session::open().await;
        let reply = smol::spawn(session.ask(&[]).await);
        for calls in &calls {
            let request = session.request("btw request").await;
            request.reply.send(tool_calls(&ids(calls))).unwrap();
        }
        if expected.is_ok() {
            let request = session.request("request after rejections").await;
            for calls in &calls {
                // Their results are in the order in which they came.
                for refusal in tool_results(&ids(calls), TOOLS_UNAVAILABLE, true).content {
                    let mut messages = request.messages.iter();
                    let is_there = messages.any(|message| message.content.contains(&refusal));
                    assert!(is_there, "{refusal:?}");
                }
            }
            request.reply.send(support::canned_reply(ANSWER)).unwrap();
        }
        assert_eq!(
            answer(reply).await,
            expected.map(str::to_owned).map_err(str::to_owned)
        );
        assert!(session.requests.is_empty());
        shutdown_manager(&session.manager).await;
    });
}

#[test_case(Ok(support::canned_reply(" \n")), NO_ANSWER; "blank answer")]
#[test_case(Err(AgentError::Config { message: PROVIDER_FAILURE.into() }), PROVIDER_FAILURE; "provider error")]
fn btw_failure_is_the_reply(response: Result<StreamResponse, AgentError>, expected: &str) {
    smol::block_on(async {
        let session = Session::open().await;
        let reply = smol::spawn(session.ask(&[]).await);
        let request = session.request("btw request").await;
        match response {
            Ok(response) => request.reply.send(response).unwrap(),
            Err(error) => request.fail.send(error).unwrap(),
        }
        assert_eq!(answer(reply).await, Err(expected.into()));
        assert!(session.messages().is_empty());
        shutdown_manager(&session.manager).await;
    });
}

/// A question is one request, whatever comes back. The agent loop would send
/// a cut answer back to be continued, and tell a model that stays silent after
/// tool calls to go on with the task.
#[test_case(ANSWER, StopReason::MaxTokens, Ok(ANSWER); "cut at the output limit")]
#[test_case("", StopReason::EndTurn, Err(NO_ANSWER); "silent after tool calls")]
fn btw_takes_the_first_reply(text: &str, stop_reason: StopReason, expected: Result<&str, &str>) {
    smol::block_on(async {
        let session = Session::open().await;
        let turn = session.send(PROMPT);
        let first = session.request("turn request").await;
        first.reply.send(tool_calls(&[FIRST_CALL])).unwrap();
        session.tool_started().await;
        session.gate("open").await;
        let next = session.request("request after the tool").await;
        next.reply.send(support::canned_reply(FINAL_REPLY)).unwrap();
        bounded_at("turn", turn.wait()).await;

        let reply = smol::spawn(session.ask(&[]).await);
        let request = session.request("btw request").await;
        request
            .reply
            .send(StreamResponse {
                stop_reason: Some(stop_reason),
                ..support::canned_reply(text)
            })
            .unwrap();
        let asked_again = async { Err(session.request("another request").await.messages) };
        let answer = async { Ok(answer(reply).await) };
        assert_eq!(
            futures_lite::future::or(answer, asked_again).await,
            Ok(expected.map(str::to_owned).map_err(str::to_owned))
        );
        shutdown_manager(&session.manager).await;
    });
}

/// A frontend drops the reply to cancel the question. It then costs nothing
/// more, and the fork's place is free: this session allows one at a time.
#[test_case(false; "before it starts")]
#[test_case(true; "while the provider answers")]
fn dropped_btw_ends_its_request(started: bool) {
    smol::block_on(async {
        let session = Session::open().await;
        let reply = session.ask(&[]).await;
        if started {
            let reply = smol::spawn(reply);
            let request = session.request("dropped btw request").await;
            drop(reply);
            wait_for_gate_drop(&request, "dropped btw request").await;
        } else {
            drop(reply);
        }
        let reply = smol::spawn(session.ask(&[]).await);
        let request = session.request("next btw request").await;
        assert!(session.requests.is_empty());
        request.reply.send(support::canned_reply(ANSWER)).unwrap();
        assert_eq!(answer(reply).await, Ok(ANSWER.into()));
        shutdown_manager(&session.manager).await;
    });
}

/// Nobody carries a question on, so the provider can drop its conversation
/// however it ends. The one it was forked from goes on.
#[test_case(false; "answered")]
#[test_case(true; "dropped while the provider answers")]
fn a_question_ends_only_its_own_conversation(dropped: bool) {
    smol::block_on(async {
        let session = Session::open().await;
        let turn = session.send(PROMPT);
        let first = session.request("turn request").await;
        first
            .reply
            .send(support::canned_reply(FINAL_REPLY))
            .unwrap();
        bounded_at("turn", turn.wait()).await;

        let reply = smol::spawn(session.ask(&[]).await);
        let btw = session.request("btw request").await;
        assert_eq!(btw.previous.unwrap().id, first.conversation_id);
        if dropped {
            drop(reply);
        } else {
            btw.reply.send(support::canned_reply(ANSWER)).unwrap();
            assert_eq!(answer(reply).await, Ok(ANSWER.into()));
        }
        loop {
            let (id, reason) = bounded_at("end", session.ended.recv_async()).await.unwrap();
            assert_eq!(id, btw.conversation_id);
            if reason == ConversationEnd::Closed {
                break;
            }
        }
        shutdown_manager(&session.manager).await;
    });
}
