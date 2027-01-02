//! Non-interactive (headless) mode: `makima --print -p "prompt"`.
//!
//! Wire format intentionally matches Claude Code so existing scripts work
//! unchanged. Keep `PrintResult` fields a strict subset of theirs. `StreamJson`
//! is JSONL with the same shape, `Text` prints the raw response only.
//!
//! We adopt new fields when Claude Code adds them but never invent our own.
//! Check their docs before changing anything here.

use std::future::Future;
use std::io::{self, Read, Write};
use std::mem;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use clap::ValueEnum;
use color_eyre::Result;
use color_eyre::eyre::{Context, eyre};
use flume::Sender;
use makima_agent::cancel::CancelToken;
use makima_agent::command::{StandardCommands, session_capabilities};
use makima_agent::headless::{
    self, FrontendProfile, InteractiveParams, ProviderPreparation, SESSION_SHUTDOWN_TIMEOUT,
    call_names, wait_limit_notice,
};
use makima_agent::session::coordinator::{SessionCoordinatorHandle, SessionOptionCatalog};
use makima_agent::session::defaults as session_defaults;
use makima_agent::session::{
    Durability, OpenRequest, SessionEvent, SessionHandle, SessionSubscription, open,
};
use makima_agent::stop::{Deferral, StopRequest};
use makima_agent::tools::offload::OffloadCleanup;
use makima_agent::turn_result::{TurnEnd, TurnResult, add_event_cost};
use makima_agent::{AgentEvent, AgentInput, DoneReason, Envelope, ImageSource};
use makima_commands::{
    CommandContent, CommandOutcome, CommandRegistry, InputDispatch, TargetHandle,
};
use makima_domain::id::{MakimaId, SessionRef, TurnId};
use makima_lua::EventHandle;
use makima_lua::orchestration::{
    ACTIVE_DISCOVERY_BOUND, AUTH_CHECK_BOUND, Discovery, HeadlessServices, ModelCatalog,
    PinnedCommandTarget, TrustedTarget,
};
use makima_providers::TokenUsage;
use makima_providers::image_file::{load_file_image, media_type_for};
use makima_storage::StateDir;
use makima_storage::session_state::StoredCall;
use makima_storage::sessions::{SessionMeta, read_prefs};
use serde::Serialize;
use serde_json::Value;
use tracing::warn;

use crate::cli::Cli;
use crate::command_attachments;
use crate::headless::{ClientOutput, HeadlessParams, start_mcp};

const UNCOMMITTED_ROOT_ERR: &str = "print root has no committed config";
const RUN_STOPPED: &str = "the run was stopped before it ended";

/// {wait}, or `None` once a stop request came first.
fn unless_stopped<T>(stop: &StopRequest, wait: impl Future<Output = T>) -> Option<T> {
    smol::block_on(futures_lite::future::or(
        async { Some(wait.await) },
        async {
            stop.requested().await;
            None
        },
    ))
}

/// {value} as a line of JSON for the client.
fn json_line(value: &impl Serialize) -> Result<String> {
    let mut line = serde_json::to_string(value)?;
    line.push('\n');
    Ok(line)
}

/// What the events already queued charged: the spend a command settled
/// before it replied, such as a compaction it waited for.
fn settled_cost(events: &SessionSubscription) -> Option<f64> {
    let mut cost = None;
    while let Some(SessionEvent::Agent(envelope)) = events.try_next() {
        add_event_cost(&mut cost, &envelope.event);
    }
    cost
}

fn load_images(paths: &[PathBuf]) -> Result<Vec<ImageSource>> {
    paths
        .iter()
        .map(|path| {
            let media_type = media_type_for(path)
                .ok_or_else(|| eyre!("unsupported image type: {}", path.display()))?;
            load_file_image(path, media_type).map_err(|e| eyre!("failed to load image: {e}"))
        })
        .collect()
}

#[derive(Clone, ValueEnum)]
pub enum OutputFormat {
    Text,
    Json,
    StreamJson,
}

#[derive(Serialize)]
struct PrintResult {
    #[serde(rename = "type")]
    result_type: &'static str,
    subtype: &'static str,
    is_error: bool,
    duration_ms: u128,
    num_turns: u32,
    result: String,
    stop_reason: Option<DoneReason>,
    session_id: SessionRef,
    total_cost_usd: f64,
    usage: TokenUsage,
}

#[derive(Default)]
struct PrintTurnState {
    result_text: String,
    is_error: bool,
    num_turns: u32,
    usage: TokenUsage,
    stop_reason: Option<DoneReason>,
}

impl PrintTurnState {
    fn accept_outcome(&mut self, envelope: &Envelope) -> bool {
        let Some(result) = TurnResult::of_root(envelope) else {
            return false;
        };
        self.num_turns = result.num_turns;
        self.usage = result.usage;
        match result.end {
            TurnEnd::Completed(reason) => self.stop_reason = Some(reason),
            TurnEnd::Cancelled => self.is_error = true,
            TurnEnd::Failed(failure) => {
                self.is_error = true;
                self.result_text = failure;
            }
        }
        true
    }
}

#[derive(Serialize)]
struct InitEvent<'a> {
    #[serde(rename = "type")]
    event_type: &'static str,
    subtype: &'static str,
    cwd: &'a str,
    session_id: &'a SessionRef,
    tools: &'a [String],
    model: &'a str,
}

#[derive(Serialize)]
struct AssistantEvent<'a> {
    #[serde(rename = "type")]
    event_type: &'static str,
    message: AssistantMessage<'a>,
    session_id: &'a SessionRef,
    #[serde(skip_serializing_if = "Option::is_none")]
    parent_tool_use_id: Option<&'a str>,
}

#[derive(Serialize)]
struct AssistantMessage<'a> {
    model: String,
    role: &'static str,
    content: &'a Value,
    usage: &'a TokenUsage,
}

#[derive(Serialize)]
struct UserEvent<'a> {
    #[serde(rename = "type")]
    event_type: &'static str,
    message: UserMessage<'a>,
    session_id: &'a SessionRef,
    #[serde(skip_serializing_if = "Option::is_none")]
    parent_tool_use_id: Option<&'a str>,
}

#[derive(Serialize)]
struct UserMessage<'a> {
    role: &'static str,
    content: &'a Value,
}

#[derive(Serialize)]
struct RetryEvent<'a> {
    #[serde(rename = "type")]
    event_type: &'static str,
    subtype: &'static str,
    attempt: u32,
    retry_delay_ms: u64,
    error: &'a str,
    session_id: &'a SessionRef,
}

enum VerboseOutput {
    /// Each event goes to the client as it comes.
    StreamJson(Sender<String>),
    Json(Vec<Value>),
}

/// What a print run's input asks for once its command, if any, has run.
enum PrintWork {
    Turn(AgentInput),
    /// A command that finished at dispatch; the turns its handler ran and
    /// waited for are already queued, and the last one is the reply.
    Completed,
    /// A command that finished at dispatch, with the text it reported.
    Reply(Result<String, String>),
    Compaction(Option<String>),
}

fn dispatch_print(
    registry: &CommandRegistry,
    target: &TargetHandle,
    literal: AgentInput,
    admission: &PinnedCommandTarget,
    stop: &StopRequest,
) -> Result<PrintWork> {
    let content = CommandContent {
        text: Arc::from(literal.message.as_str()),
        attachments: command_attachments::from_images(&literal.images),
    };
    Ok(
        match unless_stopped(
            stop,
            registry.dispatch_input_with_admission(target, content, Arc::new(admission.clone())),
        )
        .ok_or_else(|| eyre!(RUN_STOPPED))?
        {
            InputDispatch::Dispatched(CommandOutcome::AgentTurn(turn)) => {
                PrintWork::Turn(command_attachments::agent_input(turn)?)
            }
            InputDispatch::Dispatched(CommandOutcome::Completed) => PrintWork::Completed,
            InputDispatch::Dispatched(CommandOutcome::FrontendFeedback(feedback)) => {
                PrintWork::Reply(Ok(feedback.to_string()))
            }
            InputDispatch::Dispatched(CommandOutcome::Background(command)) => {
                match unless_stopped(stop, command.reply).ok_or_else(|| eyre!(RUN_STOPPED))? {
                    Ok(None) => PrintWork::Completed,
                    Ok(Some(reply)) => PrintWork::Reply(Ok(reply.to_string())),
                    Err(error) => PrintWork::Reply(Err(error.to_string())),
                }
            }
            InputDispatch::Dispatched(CommandOutcome::ManualCompaction(instructions)) => {
                PrintWork::Compaction(instructions)
            }
            InputDispatch::Dispatched(CommandOutcome::Failed(error)) => return Err(error.into()),
            InputDispatch::LiteralInput(content) => PrintWork::Turn(AgentInput::new(
                content.text.to_string(),
                command_attachments::into_images(&content.attachments)?,
            )),
        },
    )
}

impl VerboseOutput {
    fn emit(&mut self, value: &impl Serialize) -> Result<()> {
        match self {
            Self::StreamJson(client) => drop(client.send(json_line(value)?)),
            Self::Json(events) => events.push(serde_json::to_value(value)?),
        }
        Ok(())
    }
}

fn run_and_settle<T>(
    task: smol::Task<()>,
    cleanup: Option<OffloadCleanup>,
    stop: &StopRequest,
    on_cancel: impl AsyncFnOnce(Instant),
    body: impl FnOnce() -> Result<T>,
) -> Result<T> {
    let body_result = catch_unwind(AssertUnwindSafe(body));
    let deadline = Instant::now() + SESSION_SHUTDOWN_TIMEOUT;
    let settlement = catch_unwind(AssertUnwindSafe(|| {
        smol::block_on(async {
            let mut task = task;
            if matches!(&body_result, Ok(Ok(_)))
                && futures_lite::future::or(
                    async {
                        (&mut task).await;
                        true
                    },
                    async {
                        futures_lite::future::or(
                            async {
                                smol::Timer::at(deadline).await;
                            },
                            stop.requested(),
                        )
                        .await;
                        false
                    },
                )
                .await
            {
                return;
            }
            if let Some(cleanup) = &cleanup {
                cleanup.request();
            }
            futures_lite::future::or(
                async {
                    task.cancel().await;
                },
                async {
                    smol::Timer::at(deadline).await;
                },
            )
            .await;
            futures_lite::future::or(on_cancel(deadline), async {
                smol::Timer::at(deadline).await;
            })
            .await;
        });
    }));

    if let Some(cleanup) = cleanup {
        cleanup.request();
        smol::block_on(futures_lite::future::or(
            async {
                let _ = cleanup.wait().await;
            },
            async {
                smol::Timer::at(deadline).await;
            },
        ));
    }

    match (body_result, settlement) {
        (Err(body_panic), _) => resume_unwind(body_panic),
        (Ok(_), Err(task_panic)) => resume_unwind(task_panic),
        (Ok(result), Ok(())) => result,
    }
}

struct PrintSession {
    handle: SessionHandle,
    root: TrustedTarget,
    commands: TargetHandle,
    _discovery: Discovery,
}

fn start_print_session(
    params: InteractiveParams,
    prepare: ProviderPreparation,
    session_options: SessionOptionCatalog,
    lua_handle: &EventHandle,
    registry: &CommandRegistry,
    discover: impl FnOnce(&ModelCatalog, String) -> Discovery,
) -> Result<PrintSession> {
    let catalog = ModelCatalog::new(
        Arc::clone(&params.providers),
        Arc::clone(&params.model_policy),
    );
    smol::block_on(catalog.check_auth(AUTH_CHECK_BOUND));
    let active_provider = params.model.id.provider.to_string();
    let mut services =
        HeadlessServices::new("print", &catalog, lua_handle.clone()).ignore_stream_closed();
    let handle = smol::block_on(open(OpenRequest {
        params,
        durability: Durability::Ephemeral,
        options: session_options,
        model_options: catalog.listed(),
        prepare,
        services: &mut services,
    }))?;
    let bound = services.into_bound().map_err(|error| eyre!(error))?;
    let discovery = discover(&catalog, active_provider);
    smol::block_on(discovery.wait_active(ACTIVE_DISCOVERY_BOUND));
    let commands = registry.bind_target(
        session_capabilities(),
        Arc::new(bound.command_host(&handle, handle.command_host())),
    );
    bound.bind_commands(&handle, registry, &commands);
    bound.activate();
    lua_handle.save_no_preferences();
    Ok(PrintSession {
        handle,
        root: bound.root,
        commands,
        _discovery: discovery,
    })
}

/// Runs {body}, then lets the session end once its input is gone, or at once
/// after a stop request, closing the coordinator either way.
fn with_print_session<T>(
    session: PrintSession,
    stop: &StopRequest,
    body: impl FnOnce(&PrintSession) -> Result<T>,
) -> Result<T> {
    let result = catch_unwind(AssertUnwindSafe(|| body(&session)));
    let manager = session.handle.manager.clone();
    let coordinator = session.handle.coordinator.clone();
    let (task, offload_cleanup) = session.handle.into_ephemeral_shutdown();
    let task = task.ok_or_else(|| eyre!("print session task is closed"))?;
    let closing = coordinator.clone();
    let settled = run_and_settle(
        task,
        offload_cleanup,
        stop,
        async move |deadline| {
            futures_lite::future::zip(
                manager.suspend(deadline.saturating_duration_since(Instant::now())),
                async {
                    if let Err(error) = closing.close().await {
                        warn!(%error, "print session coordinator close failed");
                    }
                },
            )
            .await;
        },
        || match result {
            Ok(result) => result,
            Err(panic) => resume_unwind(panic),
        },
    );
    // A failed run already closed it, together with its agents.
    if SessionCoordinatorHandle::resolve(coordinator.session_id()).is_ok()
        && let Err(error) = smol::block_on(coordinator.close())
    {
        warn!(%error, "print session coordinator close failed");
    }
    settled
}

/// The result of a command that ran on the session without an agent turn.
fn operation_result(outcome: Result<String, String>, session_id: &SessionRef) -> PrintResult {
    let (is_error, result) = match outcome {
        Ok(text) => (false, text),
        Err(error) => (true, error),
    };
    PrintResult {
        result_type: "result",
        subtype: if is_error { "error" } else { "success" },
        is_error,
        duration_ms: 0,
        num_turns: 0,
        result,
        stop_reason: None,
        session_id: session_id.clone(),
        total_cost_usd: 0.0,
        usage: TokenUsage::default(),
    }
}

/// A run that waits for its background calls.
struct Waiting<F> {
    /// The calls last named on stderr.
    named: Vec<StoredCall>,
    /// Made once, so that the limit's clock outlives the events that arrive,
    /// and gone once it ended.
    calls: Option<Pin<Box<F>>>,
}

/// Reads the events of a run up to its last root turn, which is the reply. The
/// first turns are that of the prompt, or those that a command already ran.
/// When they succeed but leave background calls, the run goes on until the
/// calls and the turns that their results start ended, or until no turn ran
/// for {wait_limit}. A stop request ends it as a failed run.
fn collect_turns(
    session: &PrintSession,
    stop: &StopRequest,
    from_prompt: bool,
    wait_limit: Option<Duration>,
    verbose_out: &mut Option<VerboseOutput>,
    stderr: &mut impl Write,
) -> Result<(PrintTurnState, Option<f64>)> {
    let handle = &session.handle;
    let session_id = &handle.session_id;
    let manager = &handle.manager;
    let root = session.root.target.actor().map_err(|error| eyre!(error))?;
    let events = handle.events.subscribe();
    // A result can have started the next turn before this one is read.
    let goes_on = |(turn, state): &(TurnId, PrintTurnState)| {
        !state.is_error
            && (manager.awaits_background_calls()
                || root
                    .latest_ticket()
                    .is_some_and(|latest| latest.turn_id() != *turn))
    };
    let start_waiting = || Waiting {
        named: Vec::new(),
        calls: Some(Box::pin(manager.wait_finished(wait_limit))),
    };
    let mut waiting = None;
    let mut state = PrintTurnState::default();
    let mut finished = None;
    // Summed as the turns land: rates move mid-run, and only a turn knows the
    // rate it paid.
    let mut cost = None;
    let mut num_turns = 0;
    let mut usage = TokenUsage::default();
    let mut stopped = false;
    loop {
        let event = if let Some(Waiting { named, calls: wait }) = &mut waiting {
            let calls = manager.background_calls();
            // A closed stderr does not end the run.
            if !calls.is_empty() && calls != *named {
                let _ = writeln!(
                    stderr,
                    "waiting for background calls: {}",
                    call_names(&calls)
                );
                *named = calls;
            }
            let mut ended: Option<Vec<StoredCall>> = None;
            let event = match wait.as_mut() {
                Some(running) => {
                    let next = unless_stopped(
                        stop,
                        futures_lite::future::or(events.next(), async {
                            ended = Some(running.await);
                            None
                        }),
                    );
                    let Some(event) = next else {
                        stopped = true;
                        break;
                    };
                    event
                }
                None => None,
            };
            if let Some(interrupted) = ended {
                *wait = None;
                if let Some(notice) = wait_limit_notice(wait_limit, &interrupted) {
                    let _ = writeln!(stderr, "{notice}");
                }
            }
            // Work that ended has queued all its events.
            event.or_else(|| events.try_next())
        } else if from_prompt {
            let Some(event) = unless_stopped(stop, events.next()) else {
                stopped = true;
                break;
            };
            event
        } else {
            events.try_next()
        };
        let Some(SessionEvent::Agent(envelope)) = event else {
            if from_prompt || waiting.is_some() || !finished.as_ref().is_some_and(goes_on) {
                break;
            }
            waiting = Some(start_waiting());
            continue;
        };
        if matches!(envelope.event, AgentEvent::StreamClosed) {
            break;
        }
        let Envelope {
            ref event,
            ref subagent,
            ..
        } = envelope;
        let parent_tool_use_id = subagent.as_ref().map(|s| s.parent_tool_use_id.as_str());
        add_event_cost(&mut cost, event);

        match event {
            AgentEvent::TextDelta { text } => {
                if parent_tool_use_id.is_none() {
                    state.result_text.push_str(text);
                }
            }
            AgentEvent::Retry {
                attempt,
                message,
                delay_ms,
            } => {
                if let Some(out) = verbose_out {
                    out.emit(&RetryEvent {
                        event_type: "system",
                        subtype: "api_retry",
                        attempt: *attempt,
                        retry_delay_ms: *delay_ms,
                        error: message,
                        session_id,
                    })?;
                }
            }
            AgentEvent::TurnComplete(tc) => {
                if let Some(out) = verbose_out {
                    let content_value = serde_json::to_value(&tc.message.content)?;
                    out.emit(&AssistantEvent {
                        event_type: "assistant",
                        message: AssistantMessage {
                            model: tc.model.to_string(),
                            role: "assistant",
                            content: &content_value,
                            usage: &tc.usage,
                        },
                        session_id,
                        parent_tool_use_id,
                    })?;
                }
            }
            AgentEvent::ToolResultsSubmitted { message } => {
                if let Some(out) = verbose_out {
                    let content_value = serde_json::to_value(&message.content)?;
                    out.emit(&UserEvent {
                        event_type: "user",
                        message: UserMessage {
                            role: "user",
                            content: &content_value,
                        },
                        session_id,
                        parent_tool_use_id,
                    })?;
                }
            }
            AgentEvent::TurnOutcome(outcome) => {
                if state.accept_outcome(&envelope) {
                    let turn = finished.insert((outcome.turn_id(), mem::take(&mut state)));
                    num_turns += turn.1.num_turns;
                    usage += turn.1.usage;
                    let reads_on = if waiting.is_some() {
                        !turn.1.is_error
                    } else {
                        !from_prompt || goes_on(turn)
                    };
                    if !reads_on {
                        break;
                    }
                    if from_prompt {
                        waiting.get_or_insert_with(start_waiting);
                    }
                }
            }
            AgentEvent::ControlComplete { .. } => break,
            AgentEvent::ControlError { message } => {
                state.is_error = true;
                state.result_text = message.clone();
                finished = None;
                break;
            }
            _ => {}
        }
    }
    // The last turn gives the reply, and the run's totals count every turn.
    let mut state = finished.map_or(state, |(_, last)| PrintTurnState {
        num_turns,
        usage,
        ..last
    });
    if stopped {
        state.is_error = true;
        state.result_text = RUN_STOPPED.into();
        state.stop_reason = None;
    }
    Ok((state, cost))
}

/// Takes a share in {deferral} once the prompt is read, so that a stop request
/// lets the run end its session.
pub fn run(
    params: HeadlessParams,
    prompt_arg: Option<String>,
    deferral: &mut Option<Deferral>,
) -> Result<()> {
    let HeadlessParams {
        cli,
        cwd,
        model,
        config,
        permissions_config,
        timeouts,
        prompt_slots,
        defaults,
        model_policy,
        providers,
        plugin_rules,
        project_config,
        inherit_mcp,
        commands,
        command_registry,
        session_options,
        lua_handle,
        stop,
        ..
    } = params;
    let stop = &stop;
    let wait_limit = config.background_wait_limit();
    let Cli {
        images: image_paths,
        output_format: format,
        verbose,
        system_prompt: system_prompt_override,
        append_system_prompt,
        ..
    } = cli;
    let prompt = match prompt_arg {
        Some(p) => p,
        None => {
            let mut buf = String::new();
            io::stdin().read_to_string(&mut buf).context("read stdin")?;
            buf
        }
    };

    *deferral = Some(stop.defer());
    let images = load_images(&image_paths)?;
    let prefs = StateDir::resolve()
        .map(|state| read_prefs(&state))
        .unwrap_or_default();
    let defaults =
        session_defaults::resolve(defaults, &prefs, &SessionMeta::default(), true, &model);
    let literal = AgentInput::new(prompt, images);
    let _standard_commands = StandardCommands::register(&command_registry, &commands)?;
    let mcp_handle = smol::block_on(start_mcp(
        &cwd,
        project_config.clone(),
        inherit_mcp,
        command_registry.clone(),
        &config.disabled_tools,
        stop,
    ));
    // A server that ignores the end of its input outlives the session else.
    let mcp = mcp_handle.clone();

    // A send fails only once the writer ended, and `finish` says why.
    let (client, output) = ClientOutput::spawn(io::stdout(), stop);
    let terminal_result_emitted = std::cell::Cell::new(false);
    let state_dir = makima_storage::paths::state_dir().ok();
    let outcome = (|| {
        if stop.is_requested() {
            return Err(eyre!(RUN_STOPPED));
        }
        let session = start_print_session(
            InteractiveParams {
                config,
                permissions_config,
                timeouts,
                prompt_slots,
                profile: FrontendProfile::unattended(),
                mcp_handle,
                system_prompt_override,
                append_system_prompt,
                defaults,
                plugin_rules: Arc::clone(&plugin_rules),
                state_dir,
                ..InteractiveParams::new(
                    model,
                    Arc::clone(&providers),
                    model_policy,
                    lua_handle.mode_registry(),
                    project_config,
                    cwd,
                )
            },
            headless::default_preparation(providers),
            session_options,
            &lua_handle,
            &command_registry,
            |catalog, active| catalog.discover(active, |_| {}),
        )?;

        with_print_session(session, stop, |session| {
            let handle = &session.handle;
            let admission =
                PinnedCommandTarget::pin(session.root.clone()).map_err(|error| eyre!(error))?;
            let start = Instant::now();
            let work = dispatch_print(
                &command_registry,
                &session.commands,
                literal,
                &admission,
                stop,
            )?;
            let session_id = &handle.session_id;
            let (mut result, verbose_out) = match work {
                PrintWork::Turn(_) | PrintWork::Completed => {
                    let wait = match work {
                        PrintWork::Turn(input) => {
                            handle
                                .input_tx
                                .admitter()
                                .for_actor(admission.actor().map_err(|error| eyre!(error))?)
                                .submit(input)
                                .map_err(|error| eyre!(error))?;
                            true
                        }
                        _ => false,
                    };
                    let tool_names = &handle.tool_names;
                    let config = admission
                        .actor()
                        .map_err(|error| eyre!(error))?
                        .effective_config()
                        .ok_or_else(|| eyre!(UNCOMMITTED_ROOT_ERR))?;
                    let cwd = &*config.context.cwd().to_string_lossy();
                    (|| -> Result<_> {
                        let mut verbose_out = match format {
                            OutputFormat::StreamJson => {
                                Some(VerboseOutput::StreamJson(client.clone()))
                            }
                            _ if verbose => Some(VerboseOutput::Json(Vec::new())),
                            _ => None,
                        };

                        if let Some(out) = &mut verbose_out {
                            out.emit(&InitEvent {
                                event_type: "system",
                                subtype: "init",
                                cwd,
                                session_id,
                                tools: tool_names,
                                model: &config.model.id.id,
                            })?;
                        }

                        let (state, cost) = collect_turns(
                            session,
                            stop,
                            wait,
                            wait_limit,
                            &mut verbose_out,
                            &mut io::stderr(),
                        )?;
                        Ok((
                            PrintResult {
                                result_type: "result",
                                subtype: if state.is_error { "error" } else { "success" },
                                is_error: state.is_error,
                                duration_ms: 0,
                                num_turns: state.num_turns,
                                result: state.result_text,
                                stop_reason: state.stop_reason,
                                session_id: session_id.clone(),
                                // Zero on an unpriced model, which is what its turns reported too.
                                total_cost_usd: cost.unwrap_or_default(),
                                usage: state.usage,
                            },
                            verbose_out,
                        ))
                    })()?
                }
                PrintWork::Reply(reply) => {
                    let mut result = operation_result(reply, session_id);
                    result.total_cost_usd =
                        settled_cost(&handle.events.subscribe()).unwrap_or_default();
                    (result, None)
                }
                PrintWork::Compaction(instructions) => {
                    let compacting = handle.control_tx.compact_to(
                        admission.actor().map_err(|error| eyre!(error))?,
                        instructions,
                        CancelToken::none(),
                    );
                    let result = match unless_stopped(stop, compacting) {
                        Some(compacted) => PrintResult {
                            total_cost_usd: compacted.cost.unwrap_or_default(),
                            ..operation_result(compacted.result.map(|()| String::new()), session_id)
                        },
                        None => operation_result(Err(RUN_STOPPED.into()), session_id),
                    };
                    (result, None)
                }
            };
            result.duration_ms = start.elapsed().as_millis();
            match format {
                OutputFormat::Text => drop(client.send(mem::take(&mut result.result))),
                OutputFormat::Json | OutputFormat::StreamJson => {
                    let line = match verbose_out {
                        Some(VerboseOutput::Json(mut events)) => {
                            events.push(serde_json::to_value(&result)?);
                            json_line(&events)?
                        }
                        _ => json_line(&result)?,
                    };
                    drop(client.send(line));
                    terminal_result_emitted.set(true);
                }
            }
            if result.is_error {
                // The error text is already in the emitted result; a detailed
                // error report here would print it twice.
                Err(eyre!("agent run failed"))
            } else {
                Ok(())
            }
        })
    })();
    if let Some(mcp) = mcp {
        smol::block_on(mcp.shutdown());
    }
    if let (Err(error), true, false) = (
        &outcome,
        matches!(format, OutputFormat::Json | OutputFormat::StreamJson),
        terminal_result_emitted.get(),
    ) {
        let result = PrintResult {
            result_type: "result",
            subtype: "error",
            is_error: true,
            duration_ms: 0,
            num_turns: 0,
            result: error.to_string(),
            stop_reason: None,
            session_id: SessionRef::from_id(MakimaId::generate()),
            total_cost_usd: 0.0,
            usage: TokenUsage::default(),
        };
        drop(client.send(json_line(&result)?));
    }
    drop(client);
    let written = output.finish(stop).context("write the result to stdout");
    outcome.and(written)
}

#[cfg(test)]
mod tests;
