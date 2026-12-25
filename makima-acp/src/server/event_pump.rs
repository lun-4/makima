//! Projects the session's agent events onto ACP updates, requests and prompt responses.

use crate::elicitation;
use crate::permissions;
use crate::translate::{self, CallUpdates};
use agent_client_protocol_schema::AgentRequest;
use agent_client_protocol_schema::AgentResponse;
use agent_client_protocol_schema::CancelRequestNotification;
use agent_client_protocol_schema::Error as AcpError;
use agent_client_protocol_schema::Notification;
use agent_client_protocol_schema::PROTOCOL_LEVEL_METHOD_NAMES;
use agent_client_protocol_schema::PromptResponse;
use agent_client_protocol_schema::Request;
use agent_client_protocol_schema::RequestId;
use agent_client_protocol_schema::RequestPermissionRequest;
use agent_client_protocol_schema::Response;
use agent_client_protocol_schema::SessionId;
use agent_client_protocol_schema::StopReason;
use flume::Sender;
use makima_agent::ActorWorkKind;
use makima_agent::CompactionStatus;
use makima_agent::TurnFailureKind;
use makima_agent::TurnOutcome;
use makima_agent::session::AnswerRouter;
use makima_agent::session::SessionEvent;
use makima_agent::session::SessionEventPump;
use makima_agent::turn_result::add_event_cost;
use makima_agent::types::AgentEvent;
use makima_domain::LockExt;
use makima_domain::id::SessionRef;
use serde_json::Value;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use super::{
    AUTH_FAILED_MSG, EVENT_STREAM_ENDED, NEXT_OUTGOING_REQUEST_ID, OperationKind,
    PendingElicitation, PendingOperation, PendingState, finish_primary_run, json_str,
    respond_prompt, send, send_with_pending_tool_status, session_update,
};

#[allow(clippy::too_many_arguments)]
pub(super) fn start_event_pump(
    events: &Arc<SessionEventPump>,
    session_id: SessionRef,
    out_tx: Sender<Value>,
    pending: PendingState,
    elicitation: bool,
    answers: AnswerRouter,
    session: makima_agent::session::coordinator::SessionReadHandle,
    mut calls: CallUpdates,
    project_trusted: bool,
    initial_cost: Option<f64>,
) -> EventPump {
    let events = events.subscribe();
    let (stop, stopped) = flume::bounded(1);
    let task = smol::spawn(async move {
        let sid = SessionId::from(session_id.to_string());
        let mut cost_total = initial_cost;
        let mut context_window = None;
        let mut context_used = None;
        let mut stopping = false;
        loop {
            let next = if stopping {
                events.try_next()
            } else {
                match smol::future::or(async { Some(events.next().await) }, async {
                    match stopped.recv_async().await {
                        Ok(()) => None,
                        Err(_) => std::future::pending().await,
                    }
                })
                .await
                {
                    Some(next) => next,
                    None => {
                        stopping = true;
                        continue;
                    }
                }
            };
            let Some(SessionEvent::Agent(envelope)) = next else {
                break;
            };
            let run_id = envelope.presentation().unwrap_or_default();
            let turn_id = envelope.identity.and_then(|identity| identity.turn_id());
            let standalone_compaction = envelope
                .identity
                .is_some_and(|identity| matches!(identity.kind, ActorWorkKind::Compact { .. }));
            let (event, subagent) = (envelope.event, envelope.subagent);
            add_event_cost(&mut cost_total, &event);
            match &event {
                AgentEvent::TurnComplete(tc) if subagent.is_none() => {
                    context_window = Some(tc.context_window);
                    context_used =
                        Some(tc.context_size.unwrap_or_else(|| tc.usage.context_tokens()));
                }
                AgentEvent::ModelSwitched {
                    context_window: window,
                    ..
                } if subagent.is_none() => context_window = Some(*window),
                _ => {}
            }
            let is_root = subagent.is_none();
            let about_permission = matches!(
                &event,
                AgentEvent::PermissionRequest { .. } | AgentEvent::PermissionWithdrawn { .. }
            );
            if !is_root && !about_permission {
                if let AgentEvent::Question { ask, .. } = event {
                    let _ = answers.answer(ask, elicitation::DISMISSED.into());
                }
                continue;
            }

            let update = match event {
                AgentEvent::TextDelta { text } => translate::text_delta(&text),
                AgentEvent::ThinkingDelta { text } => translate::thinking_delta(&text),
                AgentEvent::ThinkingBlockEnd => translate::thinking_block_end(),
                AgentEvent::ToolPending { call, name } => calls.pending(&call, &name),
                AgentEvent::ToolStart(event) => calls.start(&event, session.cwd().as_deref()),
                AgentEvent::ToolExecutionStart { call } => match calls.execution_start(&call) {
                    Some(update) => update,
                    None => continue,
                },
                AgentEvent::ToolDone(event) => calls.done(&event, session.cwd().as_deref()),
                AgentEvent::TurnComplete(event) => translate::usage_update(&event, cost_total),
                AgentEvent::PermissionRequest {
                    call,
                    ask,
                    tool,
                    scopes,
                    called,
                    input,
                } => {
                    let request =
                        AgentRequest::RequestPermissionRequest(RequestPermissionRequest::new(
                            sid.clone(),
                            translate::permission_request(
                                &call,
                                format!("{tool}: {}", scopes.join(", ")),
                                &called,
                                (!input.is_null()).then_some(&input),
                                session.cwd().as_deref(),
                                calls.home(),
                            ),
                            permissions::permission_options(project_trusted),
                        ));
                    let request_id = NEXT_OUTGOING_REQUEST_ID.fetch_add(1, Ordering::Relaxed);
                    let mut pending = pending.lock_unpoisoned();
                    let send_request = || {
                        send_with_pending_tool_status(
                            &out_tx,
                            Request {
                                id: RequestId::Number(request_id),
                                method: Arc::from(request.method()),
                                params: Some(request),
                            },
                            "/params/toolCall",
                        );
                    };
                    if pending.refuses_asks() {
                        answers.refuse_permissions([ask]);
                    } else {
                        if let Some(turn_id) = turn_id.filter(|_| is_root) {
                            if pending.with_live_root_turn(turn_id, send_request).is_none() {
                                continue;
                            }
                        } else {
                            send_request();
                        }
                        pending.permissions.insert(request_id, ask);
                    }
                    continue;
                }
                AgentEvent::PermissionWithdrawn { call, ask } => {
                    let Some(request_id) = pending.lock_unpoisoned().withdraw_permission(&ask)
                    else {
                        continue;
                    };
                    let cancel = CancelRequestNotification::new(RequestId::Number(request_id));
                    let notification = Notification {
                        method: Arc::from(PROTOCOL_LEVEL_METHOD_NAMES.cancel_request),
                        params: Some(cancel),
                    };
                    send(&out_tx, notification);
                    // The client hears of the end of a root call anyway.
                    if is_root {
                        continue;
                    }
                    translate::permission_withdrawn(&call)
                }
                AgentEvent::Question {
                    call,
                    ask,
                    questions,
                } => {
                    let mut pending = pending.lock_unpoisoned();
                    if let Some(turn_id) = turn_id
                        && !pending.operation.as_ref().is_some_and(|operation| {
                            operation.cancelling && operation.run_id == Some(run_id)
                        })
                        && !pending
                            .cancelling_continuations
                            .iter()
                            .any(|ticket| ticket.turn_id() == turn_id)
                    {
                        let form = (elicitation && !pending.input_closed)
                            .then(|| elicitation::build_form(&questions, &sid, &call.id))
                            .flatten();
                        let request_id = pending
                            .with_live_root_turn(turn_id, || {
                                if let Some(form) = form {
                                    let request = AgentRequest::CreateElicitationRequest(form);
                                    let outgoing_id =
                                        NEXT_OUTGOING_REQUEST_ID.fetch_add(1, Ordering::Relaxed);
                                    send(
                                        &out_tx,
                                        Request {
                                            id: RequestId::Number(outgoing_id),
                                            method: Arc::from(request.method()),
                                            params: Some(request),
                                        },
                                    );
                                    Some(outgoing_id)
                                } else {
                                    let _ =
                                        answers.answer(ask.clone(), elicitation::DISMISSED.into());
                                    None
                                }
                            })
                            .flatten();
                        if let Some(request_id) = request_id {
                            pending
                                .elicitations
                                .insert(request_id, PendingElicitation { ask, turn_id });
                        }
                    }
                    continue;
                }
                AgentEvent::TurnOutcome(outcome) => {
                    let mut answered = false;
                    finish_primary_run(&pending, run_id, Some(outcome.turn_id()), |request_id| {
                        answered = true;
                        match &outcome {
                            TurnOutcome::Completed { reason, .. } => {
                                let resp = PromptResponse::new(translate::map_done_reason(*reason));
                                send(
                                    &out_tx,
                                    Response::new(
                                        request_id,
                                        Ok(AgentResponse::PromptResponse(resp)),
                                    ),
                                );
                            }
                            TurnOutcome::Cancelled { .. } => {
                                respond_prompt(&out_tx, request_id, StopReason::Cancelled);
                            }
                            TurnOutcome::Failed { failure, .. } => {
                                let error = if failure.kind == TurnFailureKind::Authentication {
                                    AcpError::auth_required()
                                        .data(Value::String(AUTH_FAILED_MSG.into()))
                                } else {
                                    AcpError::internal_error().data(json_str(&failure.user_message))
                                };
                                send(
                                    &out_tx,
                                    Response::<AgentResponse>::new(request_id, Err(error)),
                                );
                            }
                        }
                    });
                    // A turn that goes on after a restart has no request that
                    // could carry its failure.
                    match outcome {
                        TurnOutcome::Failed { failure, .. } if !answered => {
                            translate::turn_failure(&failure.user_message)
                        }
                        _ => continue,
                    }
                }
                AgentEvent::QueueItemConsumed {
                    text,
                    images,
                    already_displayed: false,
                    ..
                } => {
                    for update in translate::user_message(text, images) {
                        session_update(&out_tx, &sid, update);
                    }
                    continue;
                }
                AgentEvent::ControlComplete { .. } => {
                    finish_primary_run(&pending, run_id, None, |request_id| {
                        respond_prompt(&out_tx, request_id, StopReason::EndTurn)
                    });
                    continue;
                }
                AgentEvent::ControlError { message } => {
                    finish_primary_run(&pending, run_id, None, |request_id| {
                        let error = AcpError::internal_error().data(Value::String(message.clone()));
                        send(
                            &out_tx,
                            Response::<AgentResponse>::new(request_id, Err(error)),
                        );
                    });
                    continue;
                }
                AgentEvent::CompactionDone {
                    status,
                    error,
                    context_size,
                    cost,
                    ..
                } if standalone_compaction => {
                    // A completed compaction moves the gauge; a paid one that
                    // did not still shows its charge at the size it left.
                    if context_size.is_some() {
                        context_used = context_size;
                    }
                    if (context_size.is_some() || cost.is_some())
                        && let Some(used) = context_used
                        && let Some(window) = session.context_window().or(context_window)
                    {
                        session_update(
                            &out_tx,
                            &sid,
                            translate::context_update(used, window, cost_total),
                        );
                    }
                    finish_primary_run(&pending, run_id, None, |request_id| match status {
                        CompactionStatus::Completed => {
                            respond_prompt(&out_tx, request_id, StopReason::EndTurn)
                        }
                        CompactionStatus::Cancelled => {
                            respond_prompt(&out_tx, request_id, StopReason::Cancelled)
                        }
                        CompactionStatus::Failed => {
                            let error = AcpError::internal_error()
                                .data(Value::String(error.clone().unwrap_or_default()));
                            send(
                                &out_tx,
                                Response::<AgentResponse>::new(request_id, Err(error)),
                            );
                        }
                    });
                    continue;
                }
                _ => continue,
            };
            session_update(&out_tx, &sid, update);
        }
        let unanswered = {
            let mut pending = pending.lock_unpoisoned();
            pending.elicitations.clear();
            if pending
                .operation
                .as_ref()
                .is_some_and(|operation| operation.kind == OperationKind::PrimaryTurn)
            {
                pending.take_all()
            } else {
                let background = pending.background.take();
                pending.settled.notify(usize::MAX);
                background.into_iter().collect()
            }
        };
        for request_id in unanswered.iter().flat_map(PendingOperation::requests) {
            let error = AcpError::internal_error().data(Value::String(EVENT_STREAM_ENDED.into()));
            send(
                &out_tx,
                Response::<AgentResponse>::new(request_id, Err(error)),
            );
        }
    });
    EventPump { task, stop }
}

/// A session's event pump. Finishing it forwards what the session already
/// emitted, such as a background child's last updates, before it stops.
pub(super) struct EventPump {
    task: smol::Task<()>,
    stop: Sender<()>,
}

impl EventPump {
    #[cfg(test)]
    pub(super) fn idle() -> Self {
        Self {
            task: smol::spawn(async {}),
            stop: flume::bounded(1).0,
        }
    }

    pub(super) async fn finish(self) {
        let _ = self.stop.send(());
        self.task.await;
    }

    #[cfg(test)]
    pub(super) fn detach(self) {
        self.task.detach();
    }
}
