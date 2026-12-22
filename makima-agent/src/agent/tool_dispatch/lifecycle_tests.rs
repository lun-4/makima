//! Every run of a dispatched call ends exactly once, whoever made it and
//! however it ends.

use futures_lite::future::{or, poll_once};
use makima_config::{DefaultEffect, PermissionsConfig, ProjectConfig};
use makima_providers::{ContentBlock, Message, Role, StreamResponse, TokenUsage};
use test_case::test_case;

use super::tests::{HOOK_TOOL_NAME, HookMock};
use super::*;
use crate::agent::history::History;
use crate::cancel::{CancelToken, CancelTrigger};
use crate::permissions::{PERMISSION_DENIED_PREFIX, PermissionManager};
use crate::tools::registry::{ToolRegistry, ToolSource};
use crate::tools::test_support::{ScriptedPreToolHook, stub_call, stub_ctx};
use crate::tools::{LocalTools, TurnToolBindings, local_tool};
use crate::{AgentMode, Envelope};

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
