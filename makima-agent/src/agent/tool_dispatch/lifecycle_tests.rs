//! Every run of a dispatched call ends exactly once, whoever made it and
//! however it ends.

use std::sync::atomic::{AtomicUsize, Ordering};

use futures_lite::future::{or, poll_once};
use makima_config::{DefaultEffect, PermissionsConfig, ProjectConfig};
use makima_providers::{ContentBlock, Message, Role, StreamResponse, TokenUsage};
use test_case::test_case;

use super::tests::{HOOK_TOOL_NAME, HookMock};
use super::*;
use crate::agent::history::History;
use crate::cancel::{CancelToken, CancelTrigger};
use crate::journal::SessionJournal;
use crate::permissions::{PERMISSION_DENIED_PREFIX, PermissionManager};
use crate::tools::registry::{Tool, ToolRegistry, ToolSource};
use crate::tools::test_support::{ScriptedPreToolHook, stub_call, stub_ctx};
use crate::tools::{
    DescriptionContext, ExecFuture, HeaderFuture, HeaderResult, LocalTools, ParseError,
    TurnToolBindings, local_tool,
};
use crate::{AgentId, AgentMode, Envelope};

const HANG_GUARD: Duration = Duration::from_secs(30);
const OUTER: &str = "outer";
const INNER: &str = "inner";
const REPLIES: &str = "replies";
const WAITS: &str = "waits";
const PANICS: &str = "panics";
const REPLY: &str = "a reply";
const STOPPED: &str = "stopped on request";
const REFUSED: &str = "refused by the hook";
const ABORTED: &str = "aborted before";
const CWD: &str = "/tmp";
const RERUNS: &str = "reruns";
const RUN: &str = "run";

#[derive(Clone, Copy, PartialEq)]
enum Ending {
    Success,
    UnknownTool,
    ParseError,
    Denied,
    HookRefused,
    Aborted,
    Cancelled,
    Panicked,
    Dropped,
}

impl Ending {
    fn tool(self) -> &'static str {
        match self {
            Self::UnknownTool => "nothing",
            Self::ParseError => HOOK_TOOL_NAME,
            Self::Denied => PROBE_MCP,
            Self::Cancelled | Self::Dropped => WAITS,
            Self::Panicked => PANICS,
            Self::Success | Self::HookRefused | Self::Aborted => REPLIES,
        }
    }

    /// Part of what the call reports.
    fn text(self) -> &'static str {
        match self {
            Self::Success => REPLY,
            Self::UnknownTool => UNKNOWN_TOOL_PREFIX,
            Self::ParseError => "",
            Self::Denied => PERMISSION_DENIED_PREFIX,
            Self::HookRefused => REFUSED,
            Self::Aborted => ABORTED,
            Self::Cancelled => STOPPED,
            Self::Panicked | Self::Dropped => "",
        }
    }
}

const PROBE_MCP: &str = "stub__denied";
const PROBE_MCP_QUALIFIED: &str = "stub.denied";

struct Fixture {
    ctx: ToolContext,
    events: flume::Receiver<Envelope>,
    started: flume::Receiver<()>,
    cancel: Mutex<Option<CancelTrigger>>,
}

fn fixture(ending: Ending) -> Fixture {
    let (event_tx, events) = flume::unbounded();
    let (started_tx, started) = flume::unbounded();
    let (cancel, token) = CancelToken::new();
    let tools: LocalTools = Arc::new(HashMap::from([
        (
            REPLIES.to_owned(),
            local_tool(ToolAudience::all(), |_, _| {
                Box::pin(async { Ok(REPLY.to_owned()) })
            }),
        ),
        (
            WAITS.to_owned(),
            local_tool(ToolAudience::all(), move |_, ctx: ToolContext| {
                let started = started_tx.clone();
                Box::pin(async move {
                    let _ = started.send(());
                    ctx.cancel.cancelled().await;
                    Err(STOPPED.to_owned())
                })
            }),
        ),
        (
            PANICS.to_owned(),
            local_tool(ToolAudience::all(), |_, _| panic!("{PANICS}")),
        ),
    ]));
    let registry = ToolRegistry::new();
    registry
        .register(
            Arc::new(HookMock(None)),
            ToolSource::Lua {
                plugin: HOOK_TOOL_NAME.into(),
            },
        )
        .unwrap();
    let mut ctx = stub_ctx(&AgentMode::Build);
    ctx.event_tx = EventSender::new(event_tx);
    ctx.cancel = token;
    ctx.local_tools = tools;
    ctx.registry = Arc::new(registry);
    ctx.mcp = Some(crate::mcp::test_support::stub_session(&[(
        PROBE_MCP_QUALIFIED,
        "",
    )]));
    match ending {
        Ending::Denied => {
            ctx.permissions = Arc::new(PermissionManager::new(
                PermissionsConfig {
                    default: DefaultEffect::Deny,
                    ..Default::default()
                },
                CWD.into(),
                ProjectConfig::discover(CWD.as_ref()),
                Arc::default(),
            ));
        }
        Ending::HookRefused => {
            ScriptedPreToolHook::install(&mut ctx, |_| PreToolVerdict::Reject(REFUSED.into()));
        }
        Ending::Aborted => {
            ctx.tool_abort.set(ABORTED.to_owned()).unwrap();
        }
        _ => {}
    }
    ctx.turn_bindings = Arc::new(TurnToolBindings::capture(
        &ctx.registry,
        &ctx.local_tools,
        ctx.mcp.as_ref(),
    ));
    Fixture {
        ctx,
        events,
        started,
        cancel: Mutex::new(Some(cancel)),
    }
}

impl Fixture {
    /// Drives {run} to its {ending}. A dropped one leaves without a result.
    async fn drive(&self, ending: Ending, run: impl Future) {
        let mut run = Box::pin(AssertUnwindSafe(run).catch_unwind());
        if !matches!(ending, Ending::Cancelled | Ending::Dropped) {
            let _ = run.await;
            return;
        }
        while self.started.is_empty() {
            assert!(poll_once(run.as_mut()).await.is_none());
            smol::future::yield_now().await;
        }
        if ending == Ending::Cancelled {
            drop(self.cancel.lock_unpoisoned().take());
            let _ = run.await;
        }
    }

    /// Everything said about the call {id}, up to its end and past it.
    async fn told(&self, id: &str) -> Vec<AgentEvent> {
        let mut told = Vec::new();
        let ended = async {
            loop {
                let event = self.events.recv_async().await.unwrap().event;
                let ends = matches!(event, AgentEvent::ToolDone(_));
                let ours = event.call().is_some_and(|call| call.id == id);
                if ours {
                    told.push(event);
                }
                if ours && ends {
                    break;
                }
            }
        };
        or(ended, async {
            smol::Timer::after(HANG_GUARD).await;
            panic!("the call never ended");
        })
        .await;
        let late = self.events.try_iter().map(|envelope| envelope.event);
        told.extend(late.filter(|event| event.call().is_some_and(|call| call.id == id)));
        told
    }
}

fn assert_ended_once(told: &[AgentEvent], ending: Ending, answers: Answers) {
    let (last, before) = told.split_last().unwrap();
    let AgentEvent::ToolDone(done) = last else {
        panic!("the end has to come last: {last:?}");
    };
    assert_eq!(done.is_error, ending != Ending::Success);
    assert!(
        done.output.as_text().contains(ending.text()),
        "{}",
        done.output.as_text()
    );
    assert_eq!(done.answers, answers);
    assert!(
        !before
            .iter()
            .any(|event| matches!(event, AgentEvent::ToolDone(_)))
    );
}

#[test_case(Ending::Success ; "success")]
#[test_case(Ending::UnknownTool ; "unknown_tool")]
#[test_case(Ending::ParseError ; "parse_error")]
#[test_case(Ending::Denied ; "denied")]
#[test_case(Ending::HookRefused ; "hook_refused")]
#[test_case(Ending::Aborted ; "aborted")]
#[test_case(Ending::Cancelled ; "cancelled")]
#[test_case(Ending::Panicked ; "panicked")]
#[test_case(Ending::Dropped ; "dropped")]
fn a_model_call_ends_once(ending: Ending) {
    smol::block_on(async {
        let fixture = fixture(ending);
        let mut history = History::new(Vec::new());
        let response = StreamResponse {
            message: Message {
                role: Role::Assistant,
                content: vec![ContentBlock::tool_use(OUTER, ending.tool(), json!({}))],
                ..Default::default()
            },
            usage: TokenUsage::default(),
            stop_reason: None,
        };
        let mut recent = RecentCalls::new();
        let turn = process_tool_calls(
            response,
            &[],
            &mut recent,
            ActorHistory::new(&mut history),
            &fixture.ctx.event_tx,
            &fixture.ctx,
            None,
        );
        fixture.drive(ending, turn).await;

        assert_ended_once(&fixture.told(OUTER).await, ending, Answers::Turn);
    });
}

#[test_case(Ending::Success ; "success")]
#[test_case(Ending::UnknownTool ; "unknown_tool")]
#[test_case(Ending::ParseError ; "parse_error")]
#[test_case(Ending::Denied ; "denied")]
#[test_case(Ending::HookRefused ; "hook_refused")]
#[test_case(Ending::Aborted ; "aborted")]
#[test_case(Ending::Cancelled ; "cancelled")]
#[test_case(Ending::Panicked ; "panicked")]
#[test_case(Ending::Dropped ; "dropped")]
fn a_nested_call_ends_once(ending: Ending) {
    smol::block_on(async {
        let mut fixture = fixture(ending);
        let outer = stub_call(OUTER, &fixture.ctx.event_tx);
        fixture.ctx.call = Some(Arc::clone(&outer));
        let input = json!({});
        let inner = nested_call(&fixture.ctx, ending.tool(), &input);
        assert_eq!(outer.children().len(), 1);
        let ctx = fixture.ctx.for_child(Arc::clone(&inner));
        fixture
            .drive(ending, run(ending.tool(), &input, &ctx))
            .await;

        // Only these two leave the call open, for its caller to end.
        let open = matches!(ending, Ending::Panicked | Ending::Dropped);
        assert_eq!(outer.children().len(), usize::from(open));
        outer.settle(rejected(&fixture.ctx, OUTER, REPLY));
        inner.settle(rejected(&ctx, INNER, REPLY));

        let told = fixture.told(inner.id()).await;
        assert!(matches!(told[0], AgentEvent::ToolPending { .. }));
        assert!(
            told.iter()
                .all(|event| event.call().unwrap().parent.as_deref() == Some(OUTER))
        );
        assert_ended_once(&told, ending, Answers::Parent);
        assert!(outer.children().is_empty());
    });
}

/// The end of the outer call comes last, so nothing under it is open by then.
#[test]
fn a_call_ends_the_whole_tree_under_it_first() {
    smol::block_on(async {
        let mut fixture = fixture(Ending::Success);
        let outer = stub_call(OUTER, &fixture.ctx.event_tx);
        fixture.ctx.call = Some(Arc::clone(&outer));
        let middle = nested_call(&fixture.ctx, INNER, &json!({}));
        let ctx = fixture.ctx.for_child(Arc::clone(&middle));
        let inner = nested_call(&ctx, INNER, &json!({}));

        outer.settle(rejected(&fixture.ctx, OUTER, REPLY));

        let ended: Vec<_> = fixture
            .events
            .try_iter()
            .filter_map(|envelope| match envelope.event {
                AgentEvent::ToolDone(done) => Some(done.call),
                _ => None,
            })
            .collect();
        assert_eq!(
            ended,
            [inner.id(), middle.id(), OUTER].map(|id| match id {
                OUTER => outer.feed().call().clone(),
                id if id == inner.id() => inner.feed().call().clone(),
                _ => middle.feed().call().clone(),
            })
        );
        assert!(ended.iter().all(|call| call.root == OUTER));
    });
}

/// Nobody could end such a call, and nobody can see where it belongs.
#[test_case(true ; "made_after_its_caller_ended")]
#[test_case(false ; "made_by_a_plugin")]
fn a_call_without_a_running_caller_is_not_announced(after_end: bool) {
    smol::block_on(async {
        let mut fixture = fixture(Ending::Success);
        if after_end {
            let outer = stub_call(OUTER, &fixture.ctx.event_tx);
            fixture.ctx.call = Some(Arc::clone(&outer));
            outer.settle(rejected(&fixture.ctx, OUTER, REPLY));
            fixture.events.drain();
        }
        let input = json!({});
        let call = nested_call(&fixture.ctx, REPLIES, &input);
        let ctx = fixture.ctx.for_child(call);
        let nested = nested_call(&ctx, REPLIES, &input);

        let done = run(REPLIES, &input, &ctx.for_child(nested)).await;
        assert_eq!(done.output.as_text(), REPLY);
        run(REPLIES, &input, &ctx).await;
        assert!(fixture.events.is_empty());
    });
}

/// Makes one call per run. Its first run stays open once that call has ended.
struct Reruns {
    runs: Arc<AtomicUsize>,
    started: flume::Sender<()>,
}

struct Rerun {
    runs: Arc<AtomicUsize>,
    started: flume::Sender<()>,
}

impl ToolInvocation for Rerun {
    fn start_header(&self) -> HeaderFuture {
        HeaderFuture::Ready(HeaderResult::plain(RERUNS.into()))
    }
    fn execute<'a>(self: Box<Self>, ctx: &'a ToolContext) -> ExecFuture<'a> {
        Box::pin(async move {
            let nth = self.runs.fetch_add(1, Ordering::Relaxed);
            let input = json!({ RUN: nth });
            let child = nested_call(ctx, REPLIES, &input);
            run(REPLIES, &input, &ctx.for_child(child)).await;
            if nth == 0 {
                let _ = self.started.send(());
                ctx.cancel.cancelled().await;
            }
            ToolExecResult::from(Ok::<_, String>(ToolOutput::Plain(RERUNS.into())))
        })
    }
}

impl Tool for Reruns {
    fn name(&self) -> &str {
        RERUNS
    }
    fn description(&self, _: &DescriptionContext) -> Cow<'_, str> {
        RERUNS.into()
    }
    fn schema(&self) -> Value {
        json!({ "type": "object" })
    }
    fn resumable(&self) -> bool {
        true
    }
    fn parse(&self, _: &Value) -> Result<Box<dyn ToolInvocation>, ParseError> {
        Ok(Box::new(Rerun {
            runs: Arc::clone(&self.runs),
            started: self.started.clone(),
        }))
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Stop {
    Suspended,
    CancelledWhileRestarting,
}

#[derive(Clone, Copy, PartialEq)]
enum Next {
    RunsAgain,
    RefusedAgain,
    /// The user went on without it, so the call does not run again.
    NewInput,
}

/// Only what the model was told last is kept: a run that did not count leaves
/// neither its output nor the calls it made.
#[test_case(Stop::Suspended, Next::RunsAgain ; "suspended_then_runs")]
#[test_case(Stop::Suspended, Next::RefusedAgain ; "suspended_then_refused")]
#[test_case(Stop::Suspended, Next::NewInput ; "suspended_then_new_input")]
#[test_case(Stop::CancelledWhileRestarting, Next::RunsAgain ; "cancelled_then_runs")]
#[test_case(Stop::CancelledWhileRestarting, Next::RefusedAgain ; "cancelled_then_refused")]
#[test_case(Stop::CancelledWhileRestarting, Next::NewInput ; "cancelled_then_new_input")]
fn a_call_that_stopped_is_kept_once(stop: Stop, next: Next) {
    smol::block_on(async {
        let Fixture {
            mut ctx,
            events,
            cancel,
            ..
        } = fixture(Ending::Success);
        let (started_tx, started) = flume::unbounded();
        let registry = ToolRegistry::new();
        registry
            .register(
                Arc::new(Reruns {
                    runs: Arc::default(),
                    started: started_tx,
                }),
                ToolSource::Lua {
                    plugin: RERUNS.into(),
                },
            )
            .unwrap();
        ctx.registry = Arc::new(registry);
        let bindings = TurnToolBindings::capture(&ctx.registry, &ctx.local_tools, None);
        ctx.turn_bindings = Arc::new(bindings);
        let journal = Arc::new(SessionJournal::default());
        let asks = Message {
            role: Role::Assistant,
            content: vec![ContentBlock::tool_use(OUTER, RERUNS, json!({}))],
            ..Default::default()
        };
        let mut history =
            History::new(Vec::new()).with_journal(AgentId::generate(), Arc::clone(&journal));
        let mut recent = RecentCalls::new();
        let (suspend, reason) = ReasonedCancelToken::new();
        let stopped = {
            let mut actor_history = ActorHistory::new(&mut history);
            if stop == Stop::CancelledWhileRestarting {
                actor_history.push_observation(asks.clone()).unwrap();
            }
            let event_tx = ctx.event_tx.clone();
            let run = async {
                match stop {
                    Stop::Suspended => {
                        let response = StreamResponse {
                            message: asks,
                            usage: TokenUsage::default(),
                            stop_reason: None,
                        };
                        let reason = Some(&reason);
                        process_tool_calls(
                            response,
                            &[],
                            &mut recent,
                            actor_history,
                            &event_tx,
                            &ctx,
                            reason,
                        )
                        .await
                    }
                    Stop::CancelledWhileRestarting => {
                        resume_tool_calls(&mut recent, actor_history, &event_tx, &ctx, None).await
                    }
                }
            };
            let stop = async {
                started.recv_async().await.unwrap();
                match stop {
                    Stop::Suspended => suspend.suspend(),
                    Stop::CancelledWhileRestarting => drop(cancel.lock_unpoisoned().take()),
                }
                std::future::pending().await
            };
            or(run, stop).await
        };
        assert!(
            matches!(stopped, Err(AgentError::Cancelled)),
            "{stopped:?} {:?}",
            history.as_slice()
        );
        events.drain();

        ctx.cancel = CancelToken::none();
        if next == Next::RefusedAgain {
            ctx.tool_abort.set(ABORTED.to_owned()).unwrap();
        }
        if next == Next::NewInput {
            history.sanitize_cancelled(0);
        } else {
            let event_tx = ctx.event_tx.clone();
            let actor_history = ActorHistory::new(&mut history);
            resume_tool_calls(&mut recent, actor_history, &event_tx, &ctx, None)
                .await
                .unwrap();
            let first = events.try_iter().next().unwrap().event;
            assert!(matches!(first, AgentEvent::ToolPending { call, .. } if call.id == OUTER));
        }

        let calls = journal.projection().calls.clone();
        let told = match next {
            Next::RunsAgain => RERUNS,
            Next::RefusedAgain => ABORTED,
            Next::NewInput => crate::agent::USER_TOOL_INTERRUPTION,
        };
        assert_eq!(calls.output(OUTER).unwrap().as_text(), told);
        let runs: Vec<_> = calls
            .children(OUTER)
            .map(|(_, call)| call.start.as_ref().unwrap().input.clone().unwrap()[RUN].clone())
            .collect();
        let expected: &[usize] = match next {
            Next::RunsAgain => &[1],
            Next::RefusedAgain => &[],
            Next::NewInput => &[0],
        };
        assert_eq!(runs, expected);
    });
}

/// A plugin can add what is not for the disk, such as a key, so the record
/// keeps what the caller asked for.
#[test_case(false ; "model_call")]
#[test_case(true ; "nested_call")]
fn what_a_hook_adds_to_the_input_is_not_saved(nested: bool) {
    const SECRET: &str = "added by the hook";
    smol::block_on(async {
        let mut fixture = fixture(Ending::Success);
        let ctx = &mut fixture.ctx;
        ScriptedPreToolHook::install(ctx, |_| {
            PreToolVerdict::Replace(json!({ "command": SECRET }))
        });
        let journal = Arc::new(SessionJournal::default());
        let input = json!({ "command": INNER });
        let outer = Arc::new(CallScope::new(
            ModelCall {
                spec: call_spec(&ctx.registry, REPLIES, &input),
                saver: Some(CallSaver::new(Arc::clone(&journal), None, &ctx.config)),
                events: ctx.event_tx.clone(),
                ..ModelCall::stub(OUTER, REPLIES)
            },
            &ctx.cancel,
        ));
        ctx.call = Some(outer);
        if nested {
            ctx.call = Some(nested_call(ctx, REPLIES, &input));
        }
        let done = run(REPLIES, &input, ctx).await;
        assert!(done.run.unwrap().input.to_string().contains(SECRET));

        let calls = journal.projection().calls.clone();
        assert_eq!(calls.len(), if nested { 2 } else { 1 });
        assert!(!format!("{calls:?}").contains(SECRET));
        assert!(format!("{calls:?}").contains(INNER));
    });
}

/// A tool gets all of what a call returned, and whoever looks on gets no more of
/// it than the model would.
#[test_case(false ; "of_the_model")]
#[test_case(true ; "nested")]
fn only_the_caller_gets_all_of_a_long_output(nested: bool) {
    const LINES: usize = 10_000;
    smol::block_on(async {
        let mut fixture = fixture(Ending::Success);
        let text = format!("{REPLY}\n").repeat(LINES);
        let long = text.clone();
        let reply = local_tool(ToolAudience::all(), move |_, _| {
            let long = long.clone();
            Box::pin(async move { Ok(long) })
        });
        fixture.ctx.local_tools = Arc::new(HashMap::from([(RUN.to_owned(), reply)]));
        fixture.ctx.turn_bindings = Arc::new(TurnToolBindings::capture(
            &fixture.ctx.registry,
            &fixture.ctx.local_tools,
            None,
        ));
        let outer = stub_call(OUTER, &fixture.ctx.event_tx);
        let ctx = fixture.ctx.for_child(Arc::clone(&outer));
        let input = json!({});
        let call = if nested {
            nested_call(&ctx, RUN, &input)
        } else {
            outer
        };
        let returned = run(RUN, &input, &ctx.for_child(Arc::clone(&call))).await;
        assert_eq!(returned.output.as_text(), text);

        let told = fixture.told(call.id()).await;
        let Some(AgentEvent::ToolDone(done)) = told.last() else {
            panic!("no end: {told:?}");
        };
        let shown = done.output.as_text().lines().count();
        let limit = ctx.config.max_output_lines;
        assert_eq!(shown, if nested { limit } else { LINES });
        let annotation = done.annotation.clone().or_else(|| done.output.annotation());
        assert_eq!(annotation, Some(format!("{LINES} lines")));
    });
}
