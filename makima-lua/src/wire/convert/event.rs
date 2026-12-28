//! Agent events to their wire form and back.

use std::sync::Arc;
use std::time::Duration;

use makima_agent::actor::{
    ActorEvent, ChildDelivery, CompactionStatus, DeliveryEvent, DeliveryStatus,
};
use makima_agent::{
    ActorWorkIdentity, ActorWorkKind, AgentEvent, Answers, BufferSnapshot, CallRef,
    HistorySnapshot, SharedBuf, SubagentInfo, ToolDoneEvent, ToolRun, ToolStartEvent,
    TurnCompleteEvent,
};
use makima_domain::id::MakimaId;
use makima_protocol::buffer;
use makima_protocol::event::{self, RootNews, SessionEvent};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Error, Value, from_value, to_value};

use super::{snapshot_line, wire_lines};

fn wire_status(status: CompactionStatus) -> event::CompactionStatus {
    match status {
        CompactionStatus::Completed => event::CompactionStatus::Completed,
        CompactionStatus::Failed => event::CompactionStatus::Failed,
        CompactionStatus::Cancelled => event::CompactionStatus::Cancelled,
    }
}

fn compaction_status(status: event::CompactionStatus) -> CompactionStatus {
    match status {
        event::CompactionStatus::Completed => CompactionStatus::Completed,
        event::CompactionStatus::Failed => CompactionStatus::Failed,
        event::CompactionStatus::Cancelled => CompactionStatus::Cancelled,
    }
}

fn wire_snapshot(snapshot: &BufferSnapshot) -> buffer::BufferSnapshot {
    let BufferSnapshot { lines } = snapshot;
    buffer::BufferSnapshot {
        version: 0,
        lines: wire_lines(&[], lines),
    }
}

fn snapshot(wire: &buffer::BufferSnapshot) -> BufferSnapshot {
    let buffer::BufferSnapshot { version: _, lines } = wire;
    BufferSnapshot::from_arc(Arc::new(
        lines.iter().map(|line| snapshot_line(line)).collect(),
    ))
}

fn wire_values<T: Serialize>(items: &[T]) -> Result<Vec<Value>, Error> {
    items.iter().map(to_value).collect()
}

fn values<T: DeserializeOwned>(items: Vec<Value>) -> Result<Vec<T>, Error> {
    items.into_iter().map(from_value).collect()
}

pub(in crate::wire) fn wire_work(identity: ActorWorkIdentity) -> event::Work {
    let ActorWorkIdentity {
        agent_id,
        kind,
        presentation_id,
    } = identity;
    event::Work {
        agent: agent_id,
        kind: match kind {
            ActorWorkKind::Turn {
                operation_id,
                turn_id,
            } => event::WorkKind::Turn {
                operation: operation_id,
                turn: turn_id,
            },
            ActorWorkKind::Control { operation_id } => event::WorkKind::Control {
                operation: operation_id,
            },
            ActorWorkKind::Compact { operation_id } => event::WorkKind::Compact {
                operation: operation_id,
            },
        },
        presentation: presentation_id,
    }
}

pub(in crate::wire) fn work_identity(work: event::Work) -> ActorWorkIdentity {
    let event::Work {
        agent,
        kind,
        presentation,
    } = work;
    let kind = match kind {
        event::WorkKind::Turn { operation, turn } => ActorWorkKind::Turn {
            operation_id: operation,
            turn_id: turn,
        },
        event::WorkKind::Control { operation } => ActorWorkKind::Control {
            operation_id: operation,
        },
        event::WorkKind::Compact { operation } => ActorWorkKind::Compact {
            operation_id: operation,
        },
    };
    ActorWorkIdentity::new(agent, kind, presentation)
}

pub(in crate::wire) fn wire_subagent(info: SubagentInfo) -> event::Subagent {
    let SubagentInfo {
        agent_id,
        parent_agent_id,
        parent_tool_use_id,
        name,
        prompt,
        model,
        opts,
        // A client cancels an agent by its id.
    } = info;
    event::Subagent {
        agent: agent_id,
        parent: parent_agent_id,
        tool_call: parent_tool_use_id,
        name,
        prompt,
        model,
        settings: opts,
    }
}

pub(in crate::wire) fn subagent_info(subagent: event::Subagent) -> SubagentInfo {
    let event::Subagent {
        agent,
        parent,
        tool_call,
        name,
        prompt,
        model,
        settings,
    } = subagent;
    SubagentInfo {
        agent_id: agent,
        parent_agent_id: parent,
        parent_tool_use_id: tool_call,
        name,
        prompt,
        model,
        opts: settings,
    }
}

fn wire_call(call: CallRef) -> event::CallRef {
    let root = call.is_nested().then_some(call.root);
    event::CallRef {
        id: call.id,
        parent: call.parent,
        root,
    }
}

fn call_ref(call: event::CallRef) -> CallRef {
    let event::CallRef { id, parent, root } = call;
    CallRef {
        root: root.unwrap_or_else(|| id.clone()),
        parent,
        id,
    }
}

fn wire_answers(answers: Answers) -> event::CallAnswers {
    match answers {
        Answers::Turn => event::CallAnswers::Turn,
        Answers::Background => event::CallAnswers::Background,
        Answers::Parent => event::CallAnswers::Parent,
    }
}

fn answers(answers: event::CallAnswers) -> Answers {
    match answers {
        event::CallAnswers::Turn => Answers::Turn,
        event::CallAnswers::Background => Answers::Background,
        event::CallAnswers::Parent => Answers::Parent,
    }
}

fn wire_started(start: ToolStartEvent) -> Result<event::ToolStarted, Error> {
    let ToolStartEvent {
        call,
        tool,
        summary,
        render_header,
        annotation,
        input,
        raw_input,
        output,
        children,
    } = start;
    Ok(event::ToolStarted {
        call: wire_call(call),
        tool: tool.to_string(),
        summary,
        header: render_header.as_ref().map(wire_snapshot),
        annotation,
        input: input.map(to_value).transpose()?,
        raw_input,
        output: output.map(to_value).transpose()?,
        children,
    })
}

fn tool_start(started: event::ToolStarted) -> Result<ToolStartEvent, Error> {
    let event::ToolStarted {
        call,
        tool,
        summary,
        header,
        annotation,
        input,
        raw_input,
        output,
        children,
    } = started;
    Ok(ToolStartEvent {
        call: call_ref(call),
        tool: tool.into(),
        summary,
        render_header: header.as_ref().map(snapshot),
        annotation,
        input: input.map(from_value).transpose()?,
        raw_input,
        output: output.map(from_value).transpose()?,
        children,
    })
}

fn wire_finished(done: ToolDoneEvent) -> Result<event::ToolFinished, Error> {
    let ToolDoneEvent {
        call,
        tool,
        output,
        is_error,
        annotation,
        written_path,
        run,
        cut_short,
        answers,
    } = done;
    Ok(event::ToolFinished {
        call: wire_call(call),
        tool: tool.to_string(),
        output: to_value(output)?,
        is_error,
        annotation,
        written_path,
        run: run.map(|ToolRun { input, duration }| event::ToolRun {
            input: Arc::unwrap_or_clone(input),
            duration_us: u64::try_from(duration.as_micros()).unwrap_or(u64::MAX),
        }),
        cut_short,
        answers: wire_answers(answers),
    })
}

fn tool_done(finished: event::ToolFinished) -> Result<ToolDoneEvent, Error> {
    let event::ToolFinished {
        call,
        tool,
        output,
        is_error,
        annotation,
        written_path,
        run,
        cut_short,
        answers: to,
    } = finished;
    Ok(ToolDoneEvent {
        call: call_ref(call),
        tool: tool.into(),
        output: from_value(output)?,
        is_error,
        annotation,
        written_path,
        run: run.map(|event::ToolRun { input, duration_us }| ToolRun {
            input: Arc::new(input),
            duration: Duration::from_micros(duration_us),
        }),
        cut_short,
        answers: answers(to),
    })
}

/// `None` for an ask, which every client gets as a request, and for its end,
/// which is a notice of its own.
pub(in crate::wire) fn wire_event(event: AgentEvent) -> Result<Option<SessionEvent>, Error> {
    Ok(Some(match event {
        AgentEvent::TextDelta { text } => SessionEvent::TextDelta { text },
        AgentEvent::ThinkingDelta { text } => SessionEvent::ThinkingDelta { text },
        AgentEvent::ThinkingBlockEnd => SessionEvent::ThinkingBlockEnd,
        AgentEvent::ToolPending { call, name } => SessionEvent::ToolPending {
            call: wire_call(call),
            name,
        },
        AgentEvent::ToolStart(start) => SessionEvent::ToolStart(wire_started(*start)?),
        AgentEvent::ToolExecutionStart { call } => SessionEvent::ToolExecutionStart {
            call: wire_call(call),
        },
        AgentEvent::ToolDone(done) => SessionEvent::ToolDone(wire_finished(*done)?),
        AgentEvent::ToolMoved {
            call,
            tool,
            summary,
        } => SessionEvent::ToolMoved {
            call: wire_call(call),
            tool: tool.to_string(),
            summary,
        },
        AgentEvent::TurnComplete(turn) => {
            let TurnCompleteEvent {
                message,
                usage,
                model,
                cost,
                context_size,
                context_window,
            } = *turn;
            SessionEvent::TurnComplete {
                message: to_value(message)?,
                usage: to_value(usage)?,
                model,
                cost,
                context_size,
                context_window,
            }
        }
        AgentEvent::ToolResultsSubmitted { message } => SessionEvent::ToolResultsSubmitted {
            message: to_value(message)?,
        },
        AgentEvent::QueueItemConsumed {
            text,
            images,
            mcp_startup_notice,
            already_displayed,
        } => SessionEvent::QueueItemConsumed {
            text,
            images: wire_values(&images)?,
            mcp_startup_notice,
            already_displayed,
        },
        AgentEvent::QueueSettled => SessionEvent::QueueSettled,
        AgentEvent::ModelSwitched {
            model,
            context_window,
        } => SessionEvent::ModelSwitched {
            model,
            context_window,
        },
        AgentEvent::TurnOutcome(outcome) => SessionEvent::TurnOutcome {
            outcome: to_value(outcome)?,
        },
        AgentEvent::CompactionStarted {
            strategy,
            context_size,
            context_window,
        } => SessionEvent::CompactionStarted {
            strategy,
            context_size,
            context_window,
        },
        AgentEvent::CompactionDone {
            status,
            context_size,
            summary,
            error,
            cost,
            reported,
        } => SessionEvent::CompactionDone {
            status: wire_status(status),
            context_size,
            summary,
            error,
            cost,
            reported,
        },
        AgentEvent::Retry {
            attempt,
            message,
            delay_ms,
        } => SessionEvent::Retry {
            attempt,
            message,
            delay_ms,
        },
        AgentEvent::ControlComplete { usage } => SessionEvent::ControlComplete {
            usage: to_value(usage)?,
        },
        AgentEvent::ControlError { message } => SessionEvent::ControlError { message },
        AgentEvent::PermissionRequest { .. }
        | AgentEvent::PermissionWithdrawn { .. }
        | AgentEvent::Question { .. }
        | AgentEvent::AuthRequired { .. } => return Ok(None),
        AgentEvent::Nudge => SessionEvent::Nudge,
        AgentEvent::SubagentHistory {
            tool_use_id,
            history_epoch,
            conversation_id,
            messages,
        } => SessionEvent::SubagentHistory {
            tool_call: tool_use_id,
            history_epoch,
            conversation_id: conversation_id.map(|id| id.to_string()),
            messages: wire_values(&messages)?,
        },
        AgentEvent::SubagentClosed => SessionEvent::SubagentClosed,
        AgentEvent::HistoryRewound {
            history,
            context_size,
        } => SessionEvent::HistoryRewound {
            last: history.ids.last().copied(),
            context_size,
        },
        AgentEvent::Post(post) => SessionEvent::Post(post),
        AgentEvent::ToolSnapshot {
            call,
            snapshot,
            theme_gen,
        } => SessionEvent::ToolSnapshot {
            call: wire_call(call),
            snapshot: wire_snapshot(&snapshot),
            theme: theme_gen,
        },
        AgentEvent::ToolHeaderSnapshot {
            call,
            snapshot,
            theme_gen,
            agent,
        } => SessionEvent::ToolHeaderSnapshot {
            call: wire_call(call),
            snapshot: wire_snapshot(&snapshot),
            theme: theme_gen,
            agent,
        },
        AgentEvent::LiveToolBuf { call, body } => SessionEvent::LiveToolBuf {
            call: wire_call(call),
            buffer: wire_snapshot(&body.take()),
        },
        AgentEvent::ToolAgentLink { call, agent } => SessionEvent::ToolAgentLink {
            call: wire_call(call),
            agent,
        },
        AgentEvent::ToolBodyCleared { call } => SessionEvent::ToolBodyCleared {
            call: wire_call(call),
        },
        AgentEvent::PromptProgress {
            processed,
            total,
            cache,
        } => SessionEvent::PromptProgress {
            processed,
            total,
            cache,
        },
        AgentEvent::StreamClosed => SessionEvent::StreamClosed,
    }))
}

pub(in crate::wire) fn live_tool_buf(
    call: CallRef,
    buffer: buffer::BufferSnapshot,
) -> SessionEvent {
    SessionEvent::LiveToolBuf {
        call: wire_call(call),
        buffer,
    }
}

/// {live} makes the buffer a running call shows from its first lines, and
/// {rewound} cuts what the journal has of the agent's history after a message.
pub(in crate::wire) fn agent_event(
    event: SessionEvent,
    rewound: impl FnOnce(Option<MakimaId>) -> HistorySnapshot,
    live: impl FnOnce(&CallRef, &buffer::BufferSnapshot) -> Arc<SharedBuf>,
) -> Result<AgentEvent, Error> {
    Ok(match event {
        SessionEvent::TextDelta { text } => AgentEvent::TextDelta { text },
        SessionEvent::ThinkingDelta { text } => AgentEvent::ThinkingDelta { text },
        SessionEvent::ThinkingBlockEnd => AgentEvent::ThinkingBlockEnd,
        SessionEvent::ToolPending { call, name } => AgentEvent::ToolPending {
            call: call_ref(call),
            name,
        },
        SessionEvent::ToolStart(started) => AgentEvent::ToolStart(Box::new(tool_start(started)?)),
        SessionEvent::ToolExecutionStart { call } => AgentEvent::ToolExecutionStart {
            call: call_ref(call),
        },
        SessionEvent::ToolDone(done) => AgentEvent::ToolDone(Box::new(tool_done(done)?)),
        SessionEvent::ToolMoved {
            call,
            tool,
            summary,
        } => AgentEvent::ToolMoved {
            call: call_ref(call),
            tool: tool.into(),
            summary,
        },
        SessionEvent::TurnComplete {
            message,
            usage,
            model,
            cost,
            context_size,
            context_window,
        } => AgentEvent::TurnComplete(Box::new(TurnCompleteEvent {
            message: from_value(message)?,
            usage: from_value(usage)?,
            model,
            cost,
            context_size,
            context_window,
        })),
        SessionEvent::ToolResultsSubmitted { message } => AgentEvent::ToolResultsSubmitted {
            message: from_value(message)?,
        },
        SessionEvent::QueueItemConsumed {
            text,
            images,
            mcp_startup_notice,
            already_displayed,
        } => AgentEvent::QueueItemConsumed {
            text,
            images: values(images)?,
            mcp_startup_notice,
            already_displayed,
        },
        SessionEvent::QueueSettled => AgentEvent::QueueSettled,
        SessionEvent::ModelSwitched {
            model,
            context_window,
        } => AgentEvent::ModelSwitched {
            model,
            context_window,
        },
        SessionEvent::TurnOutcome { outcome } => AgentEvent::TurnOutcome(from_value(outcome)?),
        SessionEvent::CompactionStarted {
            strategy,
            context_size,
            context_window,
        } => AgentEvent::CompactionStarted {
            strategy,
            context_size,
            context_window,
        },
        SessionEvent::CompactionDone {
            status,
            context_size,
            summary,
            error,
            cost,
            reported,
        } => AgentEvent::CompactionDone {
            status: compaction_status(status),
            context_size,
            summary,
            error,
            cost,
            reported,
        },
        SessionEvent::Retry {
            attempt,
            message,
            delay_ms,
        } => AgentEvent::Retry {
            attempt,
            message,
            delay_ms,
        },
        SessionEvent::ControlComplete { usage } => AgentEvent::ControlComplete {
            usage: from_value(usage)?,
        },
        SessionEvent::ControlError { message } => AgentEvent::ControlError { message },
        SessionEvent::Nudge => AgentEvent::Nudge,
        SessionEvent::SubagentHistory {
            tool_call,
            history_epoch,
            conversation_id,
            messages,
        } => AgentEvent::SubagentHistory {
            tool_use_id: tool_call,
            history_epoch,
            conversation_id: conversation_id.map(Into::into),
            messages: values(messages)?,
        },
        SessionEvent::SubagentClosed => AgentEvent::SubagentClosed,
        SessionEvent::HistoryRewound { last, context_size } => AgentEvent::HistoryRewound {
            history: rewound(last),
            context_size,
        },
        SessionEvent::Post(post) => AgentEvent::Post(post),
        SessionEvent::ToolSnapshot {
            call,
            snapshot: lines,
            theme,
        } => AgentEvent::ToolSnapshot {
            call: call_ref(call),
            snapshot: snapshot(&lines),
            theme_gen: theme,
        },
        SessionEvent::ToolHeaderSnapshot {
            call,
            snapshot: lines,
            theme,
            agent,
        } => AgentEvent::ToolHeaderSnapshot {
            call: call_ref(call),
            snapshot: snapshot(&lines),
            theme_gen: theme,
            agent,
        },
        SessionEvent::LiveToolBuf { call, buffer } => {
            let call = call_ref(call);
            let body = live(&call, &buffer);
            AgentEvent::LiveToolBuf { call, body }
        }
        SessionEvent::ToolAgentLink { call, agent } => AgentEvent::ToolAgentLink {
            call: call_ref(call),
            agent,
        },
        SessionEvent::ToolBodyCleared { call } => AgentEvent::ToolBodyCleared {
            call: call_ref(call),
        },
        SessionEvent::PromptProgress {
            processed,
            total,
            cache,
        } => AgentEvent::PromptProgress {
            processed,
            total,
            cache,
        },
        SessionEvent::StreamClosed => AgentEvent::StreamClosed,
    })
}

/// `None` for what no client shows.
pub(in crate::wire) fn root_news(event: ActorEvent) -> Result<Option<RootNews>, Error> {
    Ok(match event {
        ActorEvent::Delivery(DeliveryEvent {
            delivery,
            status: DeliveryStatus::Executed { parent_turn_id },
        }) => {
            let ChildDelivery { label, result } = delivery.as_ref();
            Some(RootNews::Delivered {
                label: label.clone(),
                result: to_value(result)?,
                turn: parent_turn_id,
            })
        }
        ActorEvent::Idle { .. }
        | ActorEvent::Delivery(DeliveryEvent {
            status:
                DeliveryStatus::Accepted | DeliveryStatus::Rejected(_) | DeliveryStatus::Discarded(_),
            ..
        })
        | ActorEvent::Start { .. }
        | ActorEvent::End { .. }
        | ActorEvent::SubmissionConsumed(_)
        | ActorEvent::DeliveryContinuationFailed { .. }
        | ActorEvent::Config(_)
        | ActorEvent::CompactionDone { .. }
        | ActorEvent::Close { .. } => None,
    })
}

// TODO: this goes with the typed calls, which only tests make now.
#[cfg(test)]
pub(in crate::wire) fn actor_event(news: RootNews) -> Result<ActorEvent, Error> {
    Ok(match news {
        RootNews::Delivered {
            label,
            result,
            turn,
        } => ActorEvent::Delivery(DeliveryEvent {
            delivery: Arc::new(ChildDelivery {
                label,
                result: from_value(result)?,
            }),
            status: DeliveryStatus::Executed {
                parent_turn_id: turn,
            },
        }),
    })
}
