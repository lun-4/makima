//! Prompts, queues and the input state of agents.

use std::sync::Arc;

use makima_agent::actor::{ActorInput, TurnOrigin};
use makima_agent::manager::{AgentIncarnation, AgentInputState};
use makima_agent::{
    ActorStatus, AgentId, AgentInput, DoneReason, GraphLifecycle, ImageMediaType, ImageSource,
    McpPromptRef, PendingQueueEntry, PendingSubmission, SubmissionId, SubmitWhen, TurnOutcome,
    TurnTicket,
};
use makima_protocol::acp::{
    ContentBlock, McpPrompt, PromptMeta, PromptOrigin, PromptParams, PromptResult,
    PromptResultMeta, PromptWhen, StopReason,
};
use makima_protocol::input::{AgentLifecycle, Incarnation, InputState, TurnStatus};
use makima_protocol::queue::{GoesIn, QueueEntry, QueueEntryId, QueueEntryKind, QueueRemoveResult};
use makima_protocol::rpc::{INTERNAL_ERROR, RpcError};

use crate::wire::Prompt;

pub(in crate::wire) fn wire_lifecycle(lifecycle: GraphLifecycle) -> AgentLifecycle {
    match lifecycle {
        GraphLifecycle::Reserved => AgentLifecycle::Reserved,
        GraphLifecycle::Dormant => AgentLifecycle::Dormant,
        GraphLifecycle::Live => AgentLifecycle::Live,
        GraphLifecycle::Closing => AgentLifecycle::Closing,
        GraphLifecycle::Closed => AgentLifecycle::Closed,
        GraphLifecycle::Retired => AgentLifecycle::Retired,
        GraphLifecycle::Removed => AgentLifecycle::Removed,
    }
}

/// `None` for an agent that left the graph.
pub(in crate::wire) fn wire_input(
    session_id: &str,
    agent: AgentId,
    state: Option<AgentInputState>,
) -> InputState {
    let AgentInputState {
        lifecycle,
        actor,
        incarnation,
    } = state.unwrap_or(AgentInputState {
        lifecycle: GraphLifecycle::Removed,
        actor: None,
        incarnation: None,
    });
    let ActorInput {
        status,
        held,
        compaction_pending,
        presentation,
        queue,
        joined,
        background_calls,
    } = actor.unwrap_or(ActorInput {
        status: ActorStatus::Idle,
        held: false,
        compaction_pending: false,
        presentation: 0,
        queue: Vec::new(),
        joined: 0,
        background_calls: 0,
    });
    let goes_in = |place| match status {
        ActorStatus::Idle => None,
        _ if place < joined => Some(GoesIn::NextStep),
        ActorStatus::Running(_) | ActorStatus::Compacting(_) => Some(GoesIn::AfterTurn),
    };
    InputState {
        session_id: session_id.to_owned(),
        agent,
        lifecycle: wire_lifecycle(lifecycle),
        incarnation: incarnation.map(wire_incarnation),
        status: match status {
            ActorStatus::Idle => TurnStatus::Idle,
            ActorStatus::Running(_) => TurnStatus::Running,
            ActorStatus::Compacting(_) => TurnStatus::Compacting,
        },
        held,
        compaction_pending,
        presentation,
        queue: queue
            .into_iter()
            .enumerate()
            .map(|(place, entry)| QueueEntry {
                goes_in: goes_in(place),
                ..wire_entry(entry)
            })
            .collect(),
        background_calls,
    }
}

/// {entry} once it waits no more, with what it had besides its text.
pub(in crate::wire) fn wire_removed(entry: PendingQueueEntry) -> QueueRemoveResult {
    let images = match &entry {
        PendingQueueEntry::Message(message) => wire_content(String::new(), message.images.clone()),
        PendingQueueEntry::Compact { .. } => Vec::new(),
    };
    QueueRemoveResult {
        removed: Some(wire_entry(entry)),
        images,
    }
}

fn wire_entry(entry: PendingQueueEntry) -> QueueEntry {
    match entry {
        PendingQueueEntry::Message(message) => wire_message(message),
        PendingQueueEntry::Compact {
            operation_id,
            run_id: _,
            instructions,
        } => QueueEntry {
            id: QueueEntryId::Operation(operation_id),
            kind: QueueEntryKind::Compact { instructions },
            goes_in: None,
        },
    }
}

fn wire_message(message: PendingSubmission) -> QueueEntry {
    let SubmissionId(id) = message.id;
    QueueEntry {
        id: QueueEntryId::Submission(id),
        kind: QueueEntryKind::Message {
            turn_id: message.turn_id,
            text: message.text,
            already_displayed: message.already_displayed,
            images: message.images.len(),
        },
        goes_in: None,
    }
}

pub(crate) fn wire_incarnation(incarnation: AgentIncarnation) -> Incarnation {
    let AgentIncarnation {
        agent_id: _,
        manager_generation,
        reservation,
    } = incarnation;
    Incarnation {
        generation: manager_generation,
        reservation,
    }
}

pub(in crate::wire) fn agent_incarnation(
    agent_id: AgentId,
    incarnation: Incarnation,
) -> AgentIncarnation {
    let Incarnation {
        generation,
        reservation,
    } = incarnation;
    AgentIncarnation {
        agent_id,
        manager_generation: generation,
        reservation,
    }
}

/// The activation of {agent} that a worker names.
pub fn activation(agent: AgentId, incarnation: Incarnation) -> AgentIncarnation {
    agent_incarnation(agent, incarnation)
}

/// The text and the images of a question that a worker hands on.
pub fn question(blocks: Vec<ContentBlock>) -> Result<(String, Vec<ImageSource>), String> {
    agent_input(blocks, None).map(|input| (input.message, input.images))
}

pub(crate) fn wire_content(text: String, images: Vec<ImageSource>) -> Vec<ContentBlock> {
    let text = (!text.is_empty()).then_some(ContentBlock::Text { text });
    let images = images.into_iter().map(|image| ContentBlock::Image {
        data: image.data.as_ref().to_owned(),
        mime_type: image.media_type.mime().to_owned(),
    });
    text.into_iter().chain(images).collect()
}

pub(in crate::wire) fn wire_prompt(session_id: String, prompt: Prompt) -> PromptParams {
    let Prompt {
        agent,
        incarnation,
        text,
        images,
        mcp_prompt,
        when,
        shown,
        draws,
    } = prompt;
    PromptParams {
        session_id,
        prompt: wire_content(text, images),
        meta: PromptMeta {
            agent: Some(agent),
            incarnation: incarnation.map(wire_incarnation),
            when,
            origin: PromptOrigin::User,
            shown,
            draws,
            mcp_prompt: mcp_prompt.map(|prompt| {
                let McpPromptRef {
                    qualified_name,
                    arguments,
                } = *prompt;
                McpPrompt {
                    name: qualified_name,
                    arguments,
                }
            }),
        },
    }
}

pub(in crate::wire) fn agent_input(
    blocks: Vec<ContentBlock>,
    mcp_prompt: Option<McpPrompt>,
) -> Result<AgentInput, String> {
    let mut message = String::new();
    let mut images = Vec::new();
    for block in blocks {
        match block {
            ContentBlock::Text { text } => message.push_str(&text),
            ContentBlock::Image { data, mime_type } => {
                let media_type = ImageMediaType::from_mime(&mime_type)
                    .ok_or_else(|| format!("unsupported image type {mime_type}"))?;
                images.push(ImageSource::new(media_type, Arc::from(data)));
            }
        }
    }
    let mut input = AgentInput::new(message, images);
    input.prompt = mcp_prompt.map(|prompt| {
        let McpPrompt { name, arguments } = prompt;
        Box::new(McpPromptRef {
            qualified_name: name,
            arguments,
        })
    });
    Ok(input)
}

pub(in crate::wire) fn submit_when(when: PromptWhen) -> SubmitWhen {
    match when {
        PromptWhen::Join => SubmitWhen::Join,
        PromptWhen::Queue => SubmitWhen::Queue,
        PromptWhen::Idle => SubmitWhen::Idle,
    }
}

pub(in crate::wire) fn turn_origin(origin: PromptOrigin) -> TurnOrigin {
    match origin {
        PromptOrigin::User => TurnOrigin::User,
        PromptOrigin::Internal => TurnOrigin::Internal,
    }
}

pub(in crate::wire) async fn prompt_result(
    ticket: &TurnTicket,
    message: SubmissionId,
) -> Result<PromptResult, RpcError> {
    let stop_reason = match ticket.wait_for(message).await {
        None | Some(TurnOutcome::Cancelled { .. }) => StopReason::Cancelled,
        Some(TurnOutcome::Completed { reason, .. }) => match reason {
            DoneReason::EndTurn | DoneReason::Compact => StopReason::EndTurn,
            DoneReason::MaxTokens => StopReason::MaxTokens,
            DoneReason::MaxTurns => StopReason::MaxTurnRequests,
        },
        Some(TurnOutcome::Failed { failure, .. }) => {
            return Err(RpcError::new(INTERNAL_ERROR, failure.user_message));
        }
    };
    let meta = ticket
        .has_dropped(message)
        .then_some(PromptResultMeta { dropped: true });
    Ok(PromptResult { stop_reason, meta })
}
