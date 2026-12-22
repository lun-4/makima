//! The worker's end of a session's input: it prompts, cancels and queues, and
//! tells the client how each agent stands towards new input.

use std::collections::{HashMap, VecDeque};

use futures::FutureExt;
use futures::future::BoxFuture;
use futures::stream::{FuturesUnordered, StreamExt};
use futures_lite::future::{or, pending};
use makima_agent::input_watch::{InputMarks, InputWatch};
use makima_agent::{
    Admission, AgentConfig, AgentId, AgentInput, AgentRef, CancelToken, CancelTrigger,
    SessionMailbox, SubmissionId, SubmissionPresentation, SubmitOptions, TurnAdmissionOptions,
    TurnOrigin, TurnProvenance,
};
use makima_protocol::acp::{
    CancelMeta, CancelParams, ContentBlock, PROMPT_REFUSED_CODE, PromptMeta, PromptParams,
    SESSION_CANCEL, SESSION_PROMPT,
};
use makima_protocol::input::{
    self, AdmissionOutcome, Admitted, AgentLifecycle, BackgroundParams, BackgroundResult,
    CancelOutcome, Cancelled, CompactParams, DraftParams, Incarnation, InputState, ShellCancel,
    ShellNews, ShellNewsParams, ShellParams, TitleParams, WakeParams,
};
use makima_protocol::method::{
    QUEUE_LIST, QUEUE_REMOVE, SESSION_ADMITTED, SESSION_BACKGROUND, SESSION_CANCELLED,
    SESSION_COMPACT, SESSION_DRAFT, SESSION_INPUT, SESSION_TITLE, SESSION_WAKE, SHELL_CANCEL,
    SHELL_NEWS, SHELL_RUN,
};
use makima_protocol::queue::{
    QueueEntry, QueueEntryId, QueueList, QueueListParams, QueueRemoveParams, QueueRemoveResult,
};
use makima_protocol::rpc::{
    CodecError, INTERNAL_ERROR, INVALID_PARAMS, Notification, Request, RequestId, RpcError,
};
use serde::Serialize;
use serde_json::from_value;

use super::convert::input::{
    agent_incarnation, agent_input, prompt_result, submit_when, turn_origin, wire_entry,
    wire_input, wire_lifecycle, wire_message,
};
use super::{encode_error, encode_notification, encode_result, unknown_method};
use crate::tool_calls::SessionServices;

pub(super) struct SessionInput {
    session_id: String,
    root: AgentRef,
    watch: InputWatch,
    /// What the client knows.
    sent: HashMap<AgentId, InputState>,
    mailbox: Option<SessionMailbox>,
    wakes: Option<flume::Receiver<()>>,
    config: AgentConfig,
    /// Answers that come once something else ended.
    answers: FuturesUnordered<BoxFuture<'static, Result<String, CodecError>>>,
    /// The commands that run. Dropping one stops it.
    shells: HashMap<String, CancelTrigger>,
    news: (
        flume::Sender<ShellNewsParams>,
        flume::Receiver<ShellNewsParams>,
    ),
}

pub(super) enum InputWoken {
    Marked(InputMarks),
    Mailbox,
    Answered(Result<String, CodecError>),
    Shell(ShellNewsParams),
}

impl SessionInput {
    pub(super) fn new(session_id: String, root: AgentRef, services: SessionServices) -> Self {
        let SessionServices {
            mailbox,
            config,
            answers: _,
        } = services;
        Self {
            session_id,
            watch: root.manager().watch_inputs(),
            root,
            sent: HashMap::new(),
            wakes: mailbox.as_ref().map(SessionMailbox::watch),
            mailbox,
            config,
            answers: FuturesUnordered::new(),
            shells: HashMap::new(),
            news: flume::unbounded(),
        }
    }

    /// Cancel-safe.
    pub(super) async fn woken(&mut self) -> InputWoken {
        let Self {
            watch,
            wakes,
            answers,
            news: (_, news),
            ..
        } = self;
        or(
            async { InputWoken::Marked(watch.next().await) },
            or(
                async {
                    match wakes {
                        Some(wakes) if wakes.recv_async().await.is_ok() => InputWoken::Mailbox,
                        Some(_) | None => pending().await,
                    }
                },
                or(
                    async {
                        match answers.next().await {
                            Some(answer) => InputWoken::Answered(answer),
                            None => pending().await,
                        }
                    },
                    async {
                        match news.recv_async().await {
                            Ok(news) => InputWoken::Shell(news),
                            Err(_) => pending().await,
                        }
                    },
                ),
            ),
        )
        .await
    }

    /// An answer that is ready without waiting.
    pub(super) fn try_answer(&mut self) -> Option<Result<String, CodecError>> {
        self.answers.next().now_or_never().flatten()
    }

    pub(super) fn try_news(&self) -> Option<ShellNewsParams> {
        self.news.1.try_recv().ok()
    }

    pub(super) fn push_news(
        &mut self,
        news: ShellNewsParams,
        ready: &mut VecDeque<String>,
    ) -> Result<(), CodecError> {
        if matches!(news.news, ShellNews::Done { .. }) {
            self.shells.remove(&news.id);
        }
        ready.push_back(encode_notification(SHELL_NEWS, &news)?);
        Ok(())
    }

    /// Tells the client what it does not know yet.
    pub(super) fn push_changes(&mut self, ready: &mut VecDeque<String>) -> Result<(), CodecError> {
        self.start_mailbox_run();
        match self.watch.take() {
            Some(marks) => self.push_marked(marks, ready),
            None => Ok(()),
        }
    }

    pub(super) fn push_marked(
        &mut self,
        marks: InputMarks,
        ready: &mut VecDeque<String>,
    ) -> Result<(), CodecError> {
        let InputMarks { mut agents, graph } = marks;
        let manager = self.root.manager();
        if graph {
            let lifecycles = manager.lifecycles();
            agents.extend(
                self.sent
                    .keys()
                    .filter(|agent| !lifecycles.contains_key(agent)),
            );
            agents.extend(lifecycles.into_iter().filter_map(|(agent, lifecycle)| {
                let known = self.sent.get(&agent).map(|state| state.lifecycle);
                (known != Some(wire_lifecycle(lifecycle))).then_some(agent)
            }));
        }
        for agent in agents {
            let state = wire_input(&self.session_id, agent, manager.input_state(agent));
            if self.sent.get(&agent) == Some(&state) {
                continue;
            }
            let line = encode_notification(SESSION_INPUT, &state)?;
            if state.lifecycle != AgentLifecycle::Removed {
                self.sent.insert(agent, state);
            } else if self.sent.remove(&agent).is_none() {
                continue;
            }
            ready.push_back(line);
        }
        Ok(())
    }

    /// Runs the root for a `makima.session.notify` that asked for it, once
    /// nothing else has a claim on it. Claiming and submitting is one step for
    /// a tool's wake, which this thread admits too.
    fn start_mailbox_run(&self) {
        let Some(mailbox) = self.mailbox.as_ref().filter(|mailbox| mailbox.wakes()) else {
            return;
        };
        // Retired once the session closes or loses its lease.
        if self.root.manager().plugin_session().is_none()
            || !self.root.actor().is_ok_and(|actor| actor.is_free())
        {
            return;
        }
        let input = AgentInput {
            message: String::new(),
            images: Vec::new(),
            preamble: mailbox.claim_wake(),
            prompt: None,
        };
        // A prompt that came in between takes the messages along.
        let options = TurnAdmissionOptions {
            provenance: TurnProvenance {
                origin: TurnOrigin::Internal,
                ..Default::default()
            },
            presentation: SubmissionPresentation {
                already_displayed: true,
                ..Default::default()
            },
            ..Default::default()
        };
        if let Err(error) = self.root.admit(
            input,
            SubmitOptions {
                admission: options,
                ..Default::default()
            },
        ) {
            tracing::warn!(%error, session = %self.session_id, "mailbox wake failed");
        }
    }

    /// Performs {request} and answers it, after the state it led to.
    pub(super) fn request(
        &mut self,
        request: Request,
        ready: &mut VecDeque<String>,
    ) -> Result<(), CodecError> {
        let id = request.id.clone();
        if let Err(error) = self.perform(request, ready) {
            let error = RpcError::new(INVALID_PARAMS, error.to_string());
            ready.push_back(encode_error(id, error)?);
        }
        Ok(())
    }

    fn perform(
        &mut self,
        request: Request,
        ready: &mut VecDeque<String>,
    ) -> Result<(), CodecError> {
        let Request {
            id, method, params, ..
        } = request;
        match method.as_str() {
            SESSION_PROMPT => self.prompt(id, from_value(params)?, ready),
            SESSION_COMPACT => {
                let compacted = self.compact(from_value(params)?);
                self.answer(id, compacted, ready)
            }
            SESSION_BACKGROUND => {
                let BackgroundParams {
                    session_id: _,
                    agent,
                } = from_value(params)?;
                let moved = self
                    .root
                    .manager()
                    .move_latest_call(agent)
                    .map(|id| BackgroundResult { id })
                    .map_err(|error| error.to_string());
                self.answer(id, moved, ready)
            }
            SESSION_WAKE => {
                let WakeParams {
                    session_id: _,
                    agent,
                } = from_value(params)?;
                let agent = self.root.manager().reference(agent);
                self.answers.push(Box::pin(async move {
                    match agent.wake().await {
                        Ok(()) => encode_result(id, &()),
                        Err(error) => {
                            encode_error(id, RpcError::new(INTERNAL_ERROR, error.to_string()))
                        }
                    }
                }));
                Ok(())
            }
            QUEUE_LIST => {
                let QueueListParams {
                    session_id: _,
                    agent,
                } = from_value(params)?;
                let state = self.root.manager().input_state(agent);
                let entries = wire_input(&self.session_id, agent, state).queue;
                self.answer(id, Ok(QueueList { entries }), ready)
            }
            QUEUE_REMOVE => {
                let QueueRemoveParams {
                    session_id: _,
                    agent,
                    id: entry,
                } = from_value(params)?;
                let removed = self.remove_queued(agent, entry);
                self.answer(id, Ok(QueueRemoveResult { removed }), ready)
            }
            _ => {
                ready.push_back(encode_error(id, unknown_method(&method))?);
                Ok(())
            }
        }
    }

    fn answer<T: Serialize>(
        &mut self,
        id: RequestId,
        result: Result<T, String>,
        ready: &mut VecDeque<String>,
    ) -> Result<(), CodecError> {
        self.push_changes(ready)?;
        ready.push_back(match result {
            Ok(result) => encode_result(id, &result)?,
            Err(error) => encode_error(id, RpcError::new(INTERNAL_ERROR, error))?,
        });
        Ok(())
    }

    pub(super) fn notify(
        &mut self,
        notification: Notification,
        ready: &mut VecDeque<String>,
    ) -> Result<(), CodecError> {
        let Notification { method, params, .. } = notification;
        match method.as_str() {
            SESSION_CANCEL => {
                let CancelParams {
                    session_id: _,
                    meta: CancelMeta { agent, displayed },
                } = from_value(params)?;
                let agent = agent.unwrap_or_else(|| self.root.id());
                let outcome = match self.root.manager().local_cancel(agent, displayed) {
                    Ok((_, fence)) => CancelOutcome::Fence(fence),
                    Err(error) => CancelOutcome::Refused(error.to_string()),
                };
                self.push_changes(ready)?;
                ready.push_back(encode_notification(
                    SESSION_CANCELLED,
                    &Cancelled {
                        session_id: self.session_id.clone(),
                        agent,
                        outcome,
                    },
                )?);
            }
            SHELL_RUN => self.run_shell(from_value(params)?),
            SHELL_CANCEL => {
                let ShellCancel { session_id: _, id } = from_value(params)?;
                self.shells.remove(&id);
            }
            SESSION_DRAFT => {
                let DraftParams {
                    session_id: _,
                    draft,
                } = from_value(params)?;
                self.root.manager().journal().set_draft(draft);
            }
            SESSION_TITLE => {
                let TitleParams {
                    session_id: _,
                    title,
                } = from_value(params)?;
                self.root.manager().journal().set_title(title);
            }
            _ => tracing::warn!(%method, "unknown session call"),
        }
        Ok(())
    }

    fn prompt(
        &mut self,
        id: RequestId,
        params: PromptParams,
        ready: &mut VecDeque<String>,
    ) -> Result<(), CodecError> {
        let PromptParams {
            session_id: _,
            prompt,
            meta,
        } = params;
        let agent = meta.agent.unwrap_or_else(|| self.root.id());
        let admitted = self.admit(agent, prompt, meta);
        self.push_changes(ready)?;
        let (outcome, refused) = match admitted {
            Ok(Admission {
                ticket,
                presentation,
                starting,
            }) => {
                let id = id.clone();
                self.answers.push(Box::pin(async move {
                    match prompt_result(ticket.wait().await) {
                        Ok(result) => encode_result(id, &result),
                        Err(error) => encode_error(id, error),
                    }
                }));
                let admission = input::Admission {
                    presentation,
                    starting,
                };
                (AdmissionOutcome::Admitted(admission), None)
            }
            Err(error) => (AdmissionOutcome::Refused(error.clone()), Some(error)),
        };
        ready.push_back(encode_notification(
            SESSION_ADMITTED,
            &Admitted {
                session_id: self.session_id.clone(),
                request: id.clone(),
                agent,
                outcome,
            },
        )?);
        if let Some(error) = refused {
            ready.push_back(encode_error(id, RpcError::new(PROMPT_REFUSED_CODE, error))?);
        }
        Ok(())
    }

    fn admit(
        &self,
        agent: AgentId,
        prompt: Vec<ContentBlock>,
        meta: PromptMeta,
    ) -> Result<Admission, String> {
        let PromptMeta {
            agent: _,
            incarnation,
            when,
            origin,
            shown,
            draws,
            mcp_prompt,
        } = meta;
        let input = agent_input(prompt, mcp_prompt)?;
        // Only the root has runs.
        let after = shown.filter(|_| agent == self.root.id());
        let admission = TurnAdmissionOptions {
            when: submit_when(when),
            provenance: TurnProvenance {
                origin: turn_origin(origin),
                ..Default::default()
            },
            presentation: SubmissionPresentation {
                after,
                already_displayed: draws && after.is_some(),
                ..Default::default()
            },
            ..Default::default()
        };
        self.target(agent, incarnation)?
            .admit(
                input,
                SubmitOptions {
                    admission,
                    ..Default::default()
                },
            )
            .map_err(|error| error.to_string())
    }

    /// {agent} if it takes input, as the activation {incarnation} names.
    fn target(&self, agent: AgentId, incarnation: Option<Incarnation>) -> Result<AgentRef, String> {
        let manager = self.root.manager();
        let target = manager.lookup(agent).map_err(|error| error.to_string())?;
        match incarnation {
            Some(incarnation) => manager
                .actor_for_incarnation(&agent_incarnation(agent, incarnation))
                .map(drop),
            None => target.validate_live(),
        }
        .map_err(|error| error.to_string())?;
        Ok(target)
    }

    fn compact(&self, params: CompactParams) -> Result<(), String> {
        let CompactParams {
            session_id: _,
            agent,
            incarnation,
            instructions,
        } = params;
        let actor = self
            .target(agent, incarnation)?
            .actor()
            .map_err(|error| error.to_string())?;
        let run_id = actor.reserve_presentation(actor.presentation_id());
        actor
            .push_compact(run_id, instructions)
            .map(drop)
            .map_err(|error| error.to_string())
    }

    /// `None` when the entry already ran.
    fn remove_queued(&self, agent: AgentId, entry: QueueEntryId) -> Option<QueueEntry> {
        let actor = self.root.manager().actor(agent).ok()?;
        match entry {
            QueueEntryId::Submission(id) => {
                actor.remove_submission(SubmissionId(id)).map(wire_message)
            }
            QueueEntryId::Operation(id) => actor.remove_pending_compact(id).map(wire_entry),
        }
    }

    fn run_shell(&mut self, params: ShellParams) {
        let ShellParams {
            session_id,
            agent,
            id,
            command,
            visible,
        } = params;
        let (trigger, cancel) = CancelToken::new();
        self.shells.insert(id.clone(), trigger);
        let agent = self.root.manager().reference(agent);
        let config = self.config.clone();
        let sender = self.news.0.clone();
        smol::spawn(async move {
            let tell = |news| {
                let _ = sender.send(ShellNewsParams {
                    session_id: session_id.clone(),
                    id: id.clone(),
                    news,
                });
            };
            let ran = agent
                .run_shell(&command, visible, &config, &cancel, |content| {
                    tell(ShellNews::Output {
                        content: content.to_owned(),
                    });
                })
                .await;
            let (output, is_error) = match ran {
                Ok(output) => (output.output, output.is_error),
                Err(error) => (error.to_string(), true),
            };
            tell(ShellNews::Done { output, is_error });
        })
        .detach();
    }
}
