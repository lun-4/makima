//! Prompt work that is not a plain root turn: manual compaction, background commands and command turns.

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
use flume::Sender;
use makima_agent::AgentInput;
use makima_agent::CancelScope;
use makima_agent::cancel::CancelToken;
use makima_agent::headless::WorkCancel;
use makima_commands::AgentTurn;
use makima_commands::BackgroundCommand;
use makima_commands::CommandError;
use makima_domain::LockExt;
use makima_lua::orchestration::PinnedCommandTarget;
use serde_json::Value;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use super::content::attachment_images;
use super::{
    INTERNAL_ERROR_CODE, NEXT_OPERATION_ID, OperationKind, PendingOperation, PendingState,
    SessionState, active_operation_error, finish_operation, release_operation, respond_prompt,
    send, session_ended_error, session_registration_error, session_update,
};

pub(super) const TITLE_ARGUMENTS_LIMIT: usize = 80;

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
        let mut pending = session.pending.lock_unpoisoned();
        if pending.operation.is_some() || pending.background.is_some() {
            return Err(active_operation_error());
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

/// Runs {command} beside the session's turns. Its reply is a tool call of its
/// own, so it stays apart from the text a turn streams meanwhile.
pub(super) fn send_background_command(
    session: &SessionState,
    out_tx: &Sender<Value>,
    id: &RequestId,
    command: BackgroundCommand,
    admission: &PinnedCommandTarget,
) -> Result<(), AcpError> {
    admission.validate().map_err(session_registration_error)?;
    let operation_id = NEXT_OPERATION_ID.fetch_add(1, Ordering::Relaxed);
    let (trigger, cancel) = CancelToken::new();
    {
        let mut pending = session.pending.lock_unpoisoned();
        if pending.background.is_some()
            || pending
                .operation
                .as_ref()
                .is_some_and(|operation| operation.kind != OperationKind::PrimaryTurn)
        {
            return Err(active_operation_error());
        }
        pending.background = Some(PendingOperation {
            id: operation_id,
            request_id: id.clone(),
            kind: OperationKind::BackgroundCommand,
            run_id: None,
            cancelling: false,
            cancel: Some(WorkCancel::Control(trigger)),
            joined: Vec::new(),
        });
    }
    let pending = Arc::clone(&session.pending);
    let out_tx = out_tx.clone();
    let sid = SessionId::from(session.handle.session_id.to_string());
    smol::spawn(async move {
        let title = command_title(&command);
        let reply = cancel.race(command.reply).await;
        finish_background_command(&pending, operation_id, title, reply, &out_tx, &sid);
    })
    .detach();
    Ok(())
}

fn command_title(command: &BackgroundCommand) -> String {
    let mut arguments = command.arguments.trim().chars();
    let shown: String = arguments.by_ref().take(TITLE_ARGUMENTS_LIMIT).collect();
    let cut = if arguments.next().is_some() {
        "…"
    } else {
        ""
    };
    format!("{}: {shown}{cut}", command.name)
}

/// {reply} is `Err` when the command was cancelled.
fn finish_background_command(
    pending: &PendingState,
    operation_id: u64,
    title: String,
    reply: Result<Result<Option<Arc<str>>, CommandError>, String>,
    out_tx: &Sender<Value>,
    sid: &SessionId,
) {
    let mut pending = pending.lock_unpoisoned();
    let Some(operation) = pending.background.take_if(|op| op.id == operation_id) else {
        return;
    };
    let request_id = operation.request_id.clone();
    let cancelled = operation.cancelling;
    drop(operation);
    pending.settled.notify(usize::MAX);
    let Some(reply) = reply.ok().filter(|_| !cancelled) else {
        respond_prompt(out_tx, request_id, StopReason::Cancelled);
        return;
    };
    let (status, text) = match &reply {
        Ok(text) => (
            ToolCallStatus::Completed,
            text.as_deref().unwrap_or_default().to_owned(),
        ),
        Err(error) => (ToolCallStatus::Failed, error.to_string()),
    };
    let call = ToolCall::new(format!("command-{operation_id}"), title)
        .kind(ToolKind::Think)
        .status(status)
        .content(vec![ToolCallContent::from(ContentBlock::Text(
            TextContent::new(text.clone()),
        ))]);
    session_update(out_tx, sid, SessionUpdate::ToolCall(call));
    if reply.is_ok() {
        respond_prompt(out_tx, request_id, StopReason::EndTurn);
    } else {
        send(
            out_tx,
            Response::<AgentResponse>::new(
                request_id,
                Err(AcpError::internal_error().data(Value::String(text))),
            ),
        );
    }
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
    let submission = session
        .input_tx()
        .admitter()
        .for_actor(admission.actor().map_err(session_registration_error)?);
    // Submitting under the lock records the turn before its events can
    // reach the pump.
    let mut pending = session.pending.lock_unpoisoned();
    pending.admits_prompt()?;
    let (ticket, run_id) = submission.submit(input).map_err(|error| {
        if error.is_closed() {
            session_ended_error()
        } else {
            AcpError::new(INTERNAL_ERROR_CODE, error.to_string())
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
