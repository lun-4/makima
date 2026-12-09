//! Prompt work that is not a plain root turn: manual compaction, isolated turns and command turns.

use crate::translate;
use agent_client_protocol_schema::AgentResponse;
use agent_client_protocol_schema::ContentBlock;
use agent_client_protocol_schema::Error as AcpError;
use agent_client_protocol_schema::RequestId;
use agent_client_protocol_schema::Response;
use agent_client_protocol_schema::SessionId;
use agent_client_protocol_schema::SessionUpdate;
use agent_client_protocol_schema::StopReason;
use agent_client_protocol_schema::TextContent;
use agent_client_protocol_schema::ToolCall;
use agent_client_protocol_schema::ToolCallContent;
use agent_client_protocol_schema::ToolCallStatus;
use agent_client_protocol_schema::ToolKind;
use flume::Receiver;
use flume::Sender;
use makima_agent::AgentInput;
use makima_agent::CancelScope;
use makima_agent::agent::isolated_turn::IsolatedTurnEvent;
use makima_agent::cancel::CancelToken;
use makima_agent::headless::WorkCancel;
use makima_commands::AgentTurn;
use makima_commands::IsolatedTurn;
use makima_lua::orchestration::PinnedCommandTarget;
use serde_json::Value;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use super::content::attachment_images;
use super::{
    ACTIVE_OPERATION_MESSAGE, NEXT_OPERATION_ID, OperationKind, PendingOperation, PendingState,
    SESSION_ENDED_MESSAGE, SessionState, finish_operation, release_operation, respond_prompt, send,
    session_registration_error, session_update,
};

pub(super) const BTW_TITLE_QUESTION_LIMIT: usize = 80;

pub(super) const ISOLATED_EVENT_STREAM_ENDED: &str = "isolated turn event stream ended";

pub(super) async fn send_manual_compaction(
    session: &SessionState,
    out_tx: &Sender<Value>,
    id: &RequestId,
    instructions: Option<String>,
    admission: &PinnedCommandTarget,
) -> Result<(), AcpError> {
    let actor = admission.actor().map_err(session_registration_error)?;
    let operation_id = NEXT_OPERATION_ID.fetch_add(1, Ordering::Relaxed);
    let tool_id = format!("compact-{operation_id}");
    let (trigger, cancel) = makima_agent::cancel::CancelToken::new();
    {
        let mut pending = session.pending.lock().unwrap();
        if pending.operation.is_some() || pending.isolated.is_some() {
            return Err(AcpError::new(-32600, ACTIVE_OPERATION_MESSAGE));
        }
        pending.operation = Some(PendingOperation {
            id: operation_id,
            request_id: id.clone(),
            kind: OperationKind::ManualCompaction,
            run_id: None,
            cancelling: false,
            cancel: Some(WorkCancel::Control(trigger)),
            joined: Vec::new(),
        });
    }
    let sid = SessionId::from(session.handle.session_id.to_string());
    session_update(
        out_tx,
        &sid,
        translate::local_operation_pending(&tool_id, "Compact context"),
    );
    let (output, events) = flume::unbounded();
    if let Err(error) = session.handle.control_tx.send_to(
        actor,
        makima_agent::headless::InteractiveControl::ManualCompaction {
            instructions,
            output,
            cancel,
        },
    ) {
        release_operation(
            &session.pending,
            operation_id,
            OperationKind::ManualCompaction,
        );
        session_update(
            out_tx,
            &sid,
            translate::local_operation_terminal(&tool_id, Some(&error)),
        );
        return Err(AcpError::internal_error().data(Value::String(error)));
    }
    let pending = Arc::clone(&session.pending);
    let out_tx = out_tx.clone();
    smol::spawn(async move {
        while let Ok(event) = events.recv_async().await {
            use makima_agent::headless::ManualCompactionEvent;

            match event {
                ManualCompactionEvent::Started => {
                    session_update(&out_tx, &sid, translate::local_operation_started(&tool_id));
                }
                ManualCompactionEvent::Completed => {
                    finish_operation(
                        &pending,
                        operation_id,
                        OperationKind::ManualCompaction,
                        |request_id| {
                            session_update(
                                &out_tx,
                                &sid,
                                translate::local_operation_terminal(&tool_id, None),
                            );
                            respond_prompt(&out_tx, request_id, StopReason::EndTurn);
                        },
                    );
                    break;
                }
                ManualCompactionEvent::Cancelled => {
                    finish_operation(
                        &pending,
                        operation_id,
                        OperationKind::ManualCompaction,
                        |request_id| {
                            session_update(
                                &out_tx,
                                &sid,
                                translate::local_operation_terminal(&tool_id, Some("cancelled")),
                            );
                            respond_prompt(&out_tx, request_id, StopReason::Cancelled);
                        },
                    );
                    break;
                }
                ManualCompactionEvent::Failed(error) => {
                    finish_operation(
                        &pending,
                        operation_id,
                        OperationKind::ManualCompaction,
                        |request_id| {
                            session_update(
                                &out_tx,
                                &sid,
                                translate::local_operation_terminal(&tool_id, Some(&error)),
                            );
                            let error =
                                AcpError::internal_error().data(Value::String(error.clone()));
                            send(
                                &out_tx,
                                Response::new(request_id, Err::<AgentResponse, _>(error)),
                            );
                        },
                    );
                    break;
                }
            }
        }
        finish_operation(
            &pending,
            operation_id,
            OperationKind::ManualCompaction,
            |request_id| {
                session_update(
                    &out_tx,
                    &sid,
                    translate::local_operation_terminal(&tool_id, Some("event stream ended")),
                );
                let error = AcpError::internal_error()
                    .data(Value::String("manual compaction event stream ended".into()));
                send(
                    &out_tx,
                    Response::new(request_id, Err::<AgentResponse, _>(error)),
                );
            },
        );
    })
    .detach();
    Ok(())
}

pub(super) fn send_isolated_turn(
    session: &SessionState,
    out_tx: &Sender<Value>,
    id: &RequestId,
    turn: IsolatedTurn,
    admission: &PinnedCommandTarget,
) -> Result<(), AcpError> {
    admission.validate().map_err(session_registration_error)?;
    let images = attachment_images(&turn.content.attachments);
    let operation_id = NEXT_OPERATION_ID.fetch_add(1, Ordering::Relaxed);
    let (trigger, cancel) = CancelToken::new();
    let events = {
        let mut pending = session.pending.lock().unwrap();
        if pending.isolated.is_some()
            || pending
                .operation
                .as_ref()
                .is_some_and(|operation| operation.kind != OperationKind::PrimaryTurn)
        {
            return Err(AcpError::new(-32600, ACTIVE_OPERATION_MESSAGE));
        }
        let events = admission
            .target
            .ask_isolated(turn.content.text.to_string(), images, cancel)
            .map_err(|error| AcpError::internal_error().data(Value::String(error.to_string())))?;
        pending.isolated = Some(PendingOperation {
            id: operation_id,
            request_id: id.clone(),
            kind: OperationKind::IsolatedTurn,
            run_id: None,
            cancelling: false,
            cancel: Some(WorkCancel::Control(trigger)),
            joined: Vec::new(),
        });
        events
    };
    let pending = Arc::clone(&session.pending);
    let out_tx = out_tx.clone();
    let sid = SessionId::from(session.handle.session_id.to_string());
    let mut question = turn.content.text.trim().chars();
    let mut title = format!(
        "/btw: {}",
        question
            .by_ref()
            .take(BTW_TITLE_QUESTION_LIMIT)
            .collect::<String>()
    );
    if question.next().is_some() {
        title.push('…');
    }
    smol::spawn(async move {
        project_isolated_turn(events, &pending, operation_id, title, &out_tx, &sid).await;
    })
    .detach();
    Ok(())
}

pub(super) async fn project_isolated_turn(
    events: Receiver<IsolatedTurnEvent>,
    pending: &PendingState,
    operation_id: u64,
    title: String,
    out_tx: &Sender<Value>,
    sid: &SessionId,
) {
    let mut answer = String::new();
    let result = loop {
        match events.recv_async().await {
            Ok(IsolatedTurnEvent::TextDelta(text)) => answer.push_str(&text),
            Ok(IsolatedTurnEvent::ThinkingDelta(_)) => {}
            Ok(IsolatedTurnEvent::Discard) => answer.clear(),
            Ok(IsolatedTurnEvent::Done) => break Ok(StopReason::EndTurn),
            Ok(IsolatedTurnEvent::Cancelled) => break Ok(StopReason::Cancelled),
            Ok(IsolatedTurnEvent::Error(message)) => break Err(message),
            Err(_) => break Err(ISOLATED_EVENT_STREAM_ENDED.into()),
        }
    };

    let mut pending = pending.lock().unwrap();
    let Some(operation) = pending.isolated.take_if(|op| op.id == operation_id) else {
        return;
    };
    let result = if operation.cancelling {
        Ok(StopReason::Cancelled)
    } else {
        result
    };
    let request_id = operation.request_id.clone();
    drop(operation);
    if !matches!(result, Ok(StopReason::Cancelled)) {
        let (status, text) = match &result {
            Ok(_) => (ToolCallStatus::Completed, answer),
            Err(message) => (ToolCallStatus::Failed, message.clone()),
        };
        let call = ToolCall::new(format!("btw-{operation_id}"), title)
            .kind(ToolKind::Think)
            .status(status)
            .content(vec![ToolCallContent::from(ContentBlock::Text(
                TextContent::new(text),
            ))]);
        session_update(out_tx, sid, SessionUpdate::ToolCall(call));
    }
    match result {
        Ok(reason) => respond_prompt(out_tx, request_id, reason),
        Err(message) => send(
            out_tx,
            Response::<AgentResponse>::new(
                request_id,
                Err(AcpError::internal_error().data(Value::String(message))),
            ),
        ),
    }
    pending.settled.notify(usize::MAX);
}

pub(super) async fn send_command_turn(
    session: &SessionState,
    id: &RequestId,
    turn: AgentTurn,
    admission: &PinnedCommandTarget,
) -> Result<(), AcpError> {
    let prompt = turn.prompt.map(|prompt| makima_agent::McpPromptRef {
        qualified_name: prompt.qualified_name.to_string(),
        arguments: prompt
            .arguments
            .iter()
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect(),
    });
    let images = attachment_images(&turn.content.attachments);
    let mut input = AgentInput::new(turn.content.text.to_string(), images);
    input.prompt = prompt.map(Box::new);
    let session_ended = || AcpError::new(-32603, SESSION_ENDED_MESSAGE);
    let submission = session
        .input_tx()
        .admitter()
        .for_actor(admission.actor().map_err(session_registration_error)?);
    // Submitting under the lock records the turn before its events can
    // reach the pump.
    let mut pending = session.pending.lock().unwrap();
    pending.admits_prompt()?;
    let (ticket, run_id) = submission.submit(input).map_err(|error| {
        if error.is_closed() {
            session_ended()
        } else {
            AcpError::new(-32603, error.to_string())
        }
    })?;
    let pending = &mut *pending;
    if let Some(operation) = pending
        .operation
        .iter_mut()
        .chain(&mut pending.queued)
        .find(|operation| operation.run_id == Some(run_id))
    {
        operation.joined.push(id.clone());
        return Ok(());
    }
    let operation = PendingOperation {
        id: NEXT_OPERATION_ID.fetch_add(1, Ordering::Relaxed),
        request_id: id.clone(),
        kind: OperationKind::PrimaryTurn,
        run_id: Some(run_id),
        cancelling: false,
        cancel: Some(WorkCancel::Scope(
            CancelScope::Turn(ticket),
            session.cancellation().clone(),
        )),
        joined: Vec::new(),
    };
    if pending.operation.is_some() {
        pending.queued.push_back(operation);
    } else {
        pending.operation = Some(operation);
    }
    Ok(())
}
