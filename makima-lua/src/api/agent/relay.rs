use super::{InvocationGuard, LuaActorState};
use crate::api::ui::buf::BufHandle;
use futures::future::{Either, select};
use makima_agent::agent::tool_dispatch;
use makima_agent::tools::{CallOrigin, ToolContext, ToolLive};
use makima_agent::{AgentEvent, Envelope, EventSender, SubagentInfo, ToolDoneEvent};
use makima_providers::{TokenUsage, add_cost};
use mlua::{Function, IntoLuaMulti, Lua, Result as LuaResult};
use serde_json::Value as JsonValue;
use std::pin::pin;
use std::sync::atomic::Ordering;
use std::sync::{Arc, OnceLock, Weak};

/// Forwards subagent events to the parent, stamped with the subagent identity.
#[cfg(test)]
pub(super) async fn relay_session_events(
    sub_rx: flume::Receiver<Envelope>,
    parent_tx: EventSender,
    subagent_info: Arc<OnceLock<SubagentInfo>>,
    live_sink: Option<flume::Sender<ToolLive>>,
    silent: bool,
) {
    relay_session_events_scoped(sub_rx, parent_tx, subagent_info, live_sink, silent, None).await;
}

pub(super) async fn relay_session_events_scoped(
    sub_rx: flume::Receiver<Envelope>,
    parent_tx: EventSender,
    subagent_info: Arc<OnceLock<SubagentInfo>>,
    live_sink: Option<flume::Sender<ToolLive>>,
    silent: bool,
    state: Option<Weak<LuaActorState>>,
) {
    let mut cost = None;
    let mut usage = TokenUsage::default();
    while let Ok(mut envelope) = sub_rx.recv_async().await {
        if silent
            || state.as_ref().is_some_and(|state| {
                state
                    .upgrade()
                    .is_none_or(|state| state.detached.load(Ordering::Acquire))
            })
        {
            continue;
        }
        match &envelope.event {
            AgentEvent::TurnComplete(turn) => {
                add_cost(&mut cost, turn.cost);
                usage = turn.usage;
                if let Some(sink) = &live_sink {
                    let _ = sink.send(ToolLive::Usage(usage.format_sum_cost(cost)));
                }
            }
            // A compaction's spend reaches no `TurnComplete`.
            AgentEvent::CompactionDone {
                cost: Some(compaction),
                ..
            } => {
                add_cost(&mut cost, Some(*compaction));
                if let Some(sink) = &live_sink {
                    let _ = sink.send(ToolLive::Usage(usage.format_sum_cost(cost)));
                }
            }
            AgentEvent::ToolOutput { .. }
            | AgentEvent::ToolPending { .. }
            | AgentEvent::ToolExecutionStart { .. } => continue,
            AgentEvent::SubagentHistory { .. } if envelope.subagent.is_none() => continue,
            _ => {}
        }
        if envelope.subagent.is_none() {
            envelope.subagent = subagent_info.get().cloned();
        }
        let _ = parent_tx.send_envelope(envelope);
    }
}

/// Must use `call_async`, not `call`: callbacks that yield (highlight,
/// markdown) hit the C-call boundary otherwise.
pub(super) struct LiveCallbacks<'a> {
    pub(super) tool: &'a str,
    pub(super) authority: Option<(&'a Lua, &'a InvocationGuard)>,
    pub(super) on_buf: Option<Function>,
    pub(super) on_ann: Option<Function>,
    pub(super) on_usage: Option<Function>,
}

impl LiveCallbacks<'_> {
    pub(super) async fn deliver(&self, ev: ToolLive) {
        if let Some((lua, authority)) = self.authority
            && authority.validate(lua).is_err()
        {
            return;
        }
        let res = match ev {
            ToolLive::Buf(buf) => call_opt(&self.on_buf, BufHandle::foreign(buf)).await,
            ToolLive::Annotation(ann) => call_opt(&self.on_ann, ann).await,
            ToolLive::Usage(usage) => call_opt(&self.on_usage, usage).await,
        };
        if let Some(Err(e)) = res {
            tracing::warn!(tool = self.tool, error = %e, "call_tool callback failed");
        }
    }
}

pub(super) async fn call_opt(
    f: &Option<Function>,
    arg: impl IntoLuaMulti,
) -> Option<LuaResult<()>> {
    match f {
        Some(f) => Some(f.call_async::<()>(arg).await),
        None => None,
    }
}

/// Like `interpreter_bridge::dispatch`, but keeps the full `ToolDoneEvent`
/// (the annotation lives there) and feeds live events to `cbs` while the
/// child runs.
pub(super) async fn dispatch_racing_live(
    tctx: &ToolContext,
    name: &str,
    input: &JsonValue,
    rx: Option<flume::Receiver<ToolLive>>,
    cbs: &LiveCallbacks<'_>,
) -> ToolDoneEvent {
    let run = tool_dispatch::run(String::new(), name, input, tctx, CallOrigin::Nested);
    let Some(rx) = rx else {
        return run.await;
    };
    let mut run = pin!(run);
    loop {
        match select(run.as_mut(), pin!(rx.recv_async())).await {
            Either::Left((done, _)) => {
                while let Ok(ev) = rx.try_recv() {
                    cbs.deliver(ev).await;
                }
                return done;
            }
            Either::Right((Ok(ev), _)) => cbs.deliver(ev).await,
            // The sender is gone but no result arrived: just wait for the run.
            Either::Right((Err(_), _)) => return run.await,
        }
    }
}
