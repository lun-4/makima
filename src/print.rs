//! Non-interactive (headless) mode: `makima --print -p "prompt"`.
//!
//! Wire format intentionally matches Claude Code so existing scripts work
//! unchanged. Keep `PrintResult` fields a strict subset of theirs. `StreamJson`
//! is JSONL with the same shape, `Text` prints the raw response only.
//!
//! We adopt new fields when Claude Code adds them but never invent our own.
//! Check their docs before changing anything here.

use std::io::{self, Read};
use std::mem;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use clap::ValueEnum;
use color_eyre::Result;
use color_eyre::eyre::{Context, eyre};
use makima_agent::agent::isolated_turn::collect_answer;
use makima_agent::cancel::CancelToken;
use makima_agent::command::{self, StandardCommands, StandardCompletions, session_capabilities};
use makima_agent::headless::{
    self, FrontendProfile, InteractiveParams, ProviderPreparation, SESSION_SHUTDOWN_TIMEOUT,
};
use makima_agent::mcp::McpHandle;
use makima_agent::permissions::PluginRuleStore;
use makima_agent::session::{
    Durability, OpenRequest, SessionEvent, SessionHandle, SessionSubscription, open,
};
use makima_agent::session_coordinator::SessionOptionCatalog;
use makima_agent::session_defaults;
use makima_agent::tools::offload::OffloadCleanup;
use makima_agent::turn_result::{TurnResult, add_event_cost};
use makima_agent::{
    AgentConfig, AgentEvent, AgentInput, DoneReason, Envelope, ImageSource, PermissionsConfig,
};
use makima_commands::{
    CommandContent, CommandOutcome, CommandRegistry, InputDispatch, IsolatedTurn, TargetHandle,
};
use makima_config::{ModelPolicy, ProjectConfig, SessionDefaults};
use makima_lua::EventHandle;
use makima_lua::orchestration::{
    ACTIVE_DISCOVERY_BOUND, Discovery, HeadlessServices, ModelCatalog, PinnedCommandTarget,
    TrustedTarget,
};
use makima_providers::model::Model;
use makima_providers::{ProviderRegistry, TokenUsage};
use makima_storage::StateDir;
use makima_storage::id::{MakimaId, SessionRef};
use makima_storage::sessions::{SessionMeta, read_prefs};
use serde::Serialize;
use serde_json::Value;

use crate::command_attachments;

const UNCOMMITTED_ROOT_ERR: &str = "print root has no committed config";

/// What the events already queued charged: the spend a command settled
/// before it replied, such as a compaction it waited for.
fn settled_cost(events: &SessionSubscription) -> Option<f64> {
    let mut cost = None;
    while let Some(SessionEvent::Agent(envelope)) = events.try_next() {
        add_event_cost(&mut cost, &envelope.event);
    }
    cost
}

/// Starts the project's MCP servers and waits until their tools are listed.
pub(crate) async fn start_mcp(
    cwd: &Path,
    project_config: ProjectConfig,
    commands: CommandRegistry,
) -> Option<McpHandle> {
    let (handle, errors) =
        makima_agent::mcp::start_with_commands(cwd, project_config, commands).await;
    if let Some(handle) = &handle {
        handle.ready().await;
    }
    if !errors.is_empty() {
        eprintln!("MCP config error: {errors}");
    }
    handle
}

fn load_images(paths: &[PathBuf]) -> Result<Vec<ImageSource>> {
    paths
        .iter()
        .map(|path| {
            let media_type = makima_ui::image::media_type_for(path)
                .ok_or_else(|| eyre!("unsupported image type: {}", path.display()))?;
            makima_ui::image::load_file_image(path, media_type)
                .map_err(|e| eyre!("failed to load image: {e}"))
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
        self.stop_reason = result.stop_reason.or(self.stop_reason);
        self.is_error |= result.is_error;
        if let Some(failure) = result.failure {
            self.result_text = failure;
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
    model: &'a str,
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
    StreamJson,
    Json(Vec<Value>),
}

/// What a print run's input asks for once its command, if any, has run.
enum PrintWork {
    Turn(AgentInput),
    /// A command that finished at dispatch; the turns its handler ran and
    /// waited for are already queued, and the last one is the reply.
    Completed,
    /// A command that finished at dispatch, with the text it reported.
    Reply(String),
    IsolatedTurn(IsolatedTurn),
    Compaction(Option<String>),
}

fn dispatch_print(
    registry: &CommandRegistry,
    target: &TargetHandle,
    literal: AgentInput,
    admission: &PinnedCommandTarget,
) -> Result<PrintWork> {
    let content = CommandContent {
        text: Arc::from(literal.message.as_str()),
        attachments: command_attachments::from_images(&literal.images),
    };
    Ok(
        match smol::block_on(registry.dispatch_input_with_admission(
            target,
            content,
            Arc::new(admission.clone()),
        )) {
            InputDispatch::Dispatched(CommandOutcome::AgentTurn(turn)) => {
                PrintWork::Turn(command_attachments::agent_input(turn)?)
            }
            InputDispatch::Dispatched(CommandOutcome::Completed) => PrintWork::Completed,
            InputDispatch::Dispatched(CommandOutcome::FrontendFeedback(feedback)) => {
                PrintWork::Reply(feedback.to_string())
            }
            InputDispatch::Dispatched(CommandOutcome::IsolatedTurn(turn)) => {
                PrintWork::IsolatedTurn(turn)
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
            Self::StreamJson => println!("{}", serde_json::to_string(value)?),
            Self::Json(events) => events.push(serde_json::to_value(value)?),
        }
        Ok(())
    }
}

fn run_and_settle<T>(
    task: smol::Task<()>,
    cleanup: Option<OffloadCleanup>,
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
                        smol::Timer::at(deadline).await;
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
    let catalog = ModelCatalog::offline(Arc::clone(&params.providers), &params.model_policy);
    let active_provider = params.model.provider.to_string();
    let mut services =
        HeadlessServices::new("print", &catalog, lua_handle.clone()).ignore_stream_closed();
    let handle = smol::block_on(open(OpenRequest {
        params,
        durability: Durability::Ephemeral,
        options: session_options,
        model_options: catalog.snapshot(),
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

/// Runs {body}, then lets the session end once its input is gone, closing
/// the coordinator either way.
fn with_print_session<T>(
    session: PrintSession,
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
        async move |deadline| {
            futures_lite::future::zip(
                manager.suspend(deadline.saturating_duration_since(Instant::now())),
                async {
                    let _ = closing.close().await;
                },
            )
            .await;
        },
        || match result {
            Ok(result) => result,
            Err(panic) => resume_unwind(panic),
        },
    );
    let _ = smol::block_on(coordinator.close());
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

#[allow(clippy::too_many_arguments)]
pub fn run(
    cwd: PathBuf,
    model: &Model,
    prompt_arg: Option<String>,
    image_paths: Vec<PathBuf>,
    format: OutputFormat,
    verbose: bool,
    config: AgentConfig,
    permissions_config: PermissionsConfig,
    timeouts: makima_providers::Timeouts,
    lua_handle: EventHandle,
    defaults: SessionDefaults,
    model_policy: Arc<ModelPolicy>,
    providers: Arc<ProviderRegistry>,
    system_prompt_override: Option<String>,
    append_system_prompt: Option<String>,
    plugin_rules: Arc<PluginRuleStore>,
    commands: &[command::CustomCommand],
    command_registry: CommandRegistry,
    project_config: ProjectConfig,
) -> Result<()> {
    let prompt = match prompt_arg {
        Some(p) => p,
        None => {
            let mut buf = String::new();
            io::stdin().read_to_string(&mut buf).context("read stdin")?;
            buf
        }
    };

    let images = load_images(&image_paths)?;
    let prefs = StateDir::resolve()
        .map(|state| read_prefs(&state))
        .unwrap_or_default();
    let defaults =
        session_defaults::resolve(defaults, &prefs, &SessionMeta::default(), true, model);
    let literal = AgentInput::new(prompt, images);
    let _standard_commands =
        StandardCommands::register(&command_registry, commands, StandardCompletions::default())?;
    let session_options = lua_handle.session_option_catalog();
    let mcp_handle = smol::block_on(start_mcp(
        &cwd,
        project_config.clone(),
        command_registry.clone(),
    ));

    let terminal_result_emitted = std::cell::Cell::new(false);
    let state_dir = makima_storage::paths::state_dir().ok();
    let outcome = (|| {
        let session = start_print_session(
            InteractiveParams {
                config,
                permissions_config,
                timeouts,
                prompt_slots: lua_handle.prompt_slot_source(),
                profile: FrontendProfile::unattended(),
                mcp_handle,
                system_prompt_override,
                append_system_prompt,
                defaults,
                plugin_rules: Arc::clone(&plugin_rules),
                state_dir,
                ..InteractiveParams::new(
                    model.clone(),
                    Arc::clone(&providers),
                    Arc::clone(&model_policy),
                    lua_handle.mode_registry(),
                    project_config,
                    cwd,
                )
            },
            headless::default_preparation(providers),
            session_options,
            &lua_handle,
            &command_registry,
            |catalog, active| catalog.discover(Arc::clone(&model_policy), active, |_| {}),
        )?;

        with_print_session(session, |session| {
            let handle = &session.handle;
            let admission =
                PinnedCommandTarget::pin(session.root.clone()).map_err(|error| eyre!(error))?;
            let work = dispatch_print(&command_registry, &session.commands, literal, &admission)?;
            let session_id = &handle.session_id;
            let start = Instant::now();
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
                    let events = handle.events.subscribe();
                    let next = || {
                        if wait {
                            smol::block_on(events.next())
                        } else {
                            events.try_next()
                        }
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
                            OutputFormat::StreamJson => Some(VerboseOutput::StreamJson),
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
                                model: &config.model.id,
                            })?;
                        }

                        let mut state = PrintTurnState::default();
                        let mut finished = None;
                        // Summed as the turns land: rates move mid-run, and only a turn knows the
                        // rate it paid.
                        let mut cost = None;

                        while let Some(SessionEvent::Agent(envelope)) = next() {
                            if matches!(envelope.event, AgentEvent::StreamClosed) {
                                break;
                            }
                            let Envelope {
                                ref event,
                                ref subagent,
                                ..
                            } = envelope;
                            let parent_tool_use_id =
                                subagent.as_ref().map(|s| s.parent_tool_use_id.as_str());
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
                                    if let Some(out) = &mut verbose_out {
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
                                    if let Some(out) = &mut verbose_out {
                                        let content_value =
                                            serde_json::to_value(&tc.message.content)?;
                                        out.emit(&AssistantEvent {
                                            event_type: "assistant",
                                            message: AssistantMessage {
                                                model: &tc.model,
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
                                    if let Some(out) = &mut verbose_out {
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
                                AgentEvent::TurnOutcome(_) => {
                                    if state.accept_outcome(&envelope) {
                                        if wait {
                                            break;
                                        }
                                        finished = Some(mem::take(&mut state));
                                    }
                                }
                                AgentEvent::ControlComplete { .. } => break,
                                AgentEvent::ControlError { message } => {
                                    state.is_error = true;
                                    state.result_text = message.clone();
                                    break;
                                }
                                _ => {}
                            }
                        }
                        let state = finished.unwrap_or(state);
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
                PrintWork::IsolatedTurn(turn) => {
                    let images = command_attachments::into_images(&turn.content.attachments)?;
                    admission.validate().map_err(|error| eyre!(error))?;
                    let answer = admission
                        .target
                        .ask_isolated(turn.content.text.to_string(), images, CancelToken::none())
                        .map_err(|error| error.to_string());
                    let answer = smol::block_on(async { collect_answer(answer?).await });
                    (operation_result(answer, session_id), None)
                }
                PrintWork::Reply(text) => {
                    let mut result = operation_result(Ok(text), session_id);
                    result.total_cost_usd =
                        settled_cost(&handle.events.subscribe()).unwrap_or_default();
                    (result, None)
                }
                PrintWork::Compaction(instructions) => {
                    let compacted = smol::block_on(handle.control_tx.compact_to(
                        admission.actor().map_err(|error| eyre!(error))?,
                        instructions,
                        CancelToken::none(),
                    ));
                    let mut result =
                        operation_result(compacted.result.map(|()| String::new()), session_id);
                    result.total_cost_usd = compacted.cost.unwrap_or_default();
                    (result, None)
                }
            };
            result.duration_ms = start.elapsed().as_millis();
            match format {
                OutputFormat::Text => print!("{}", result.result),
                OutputFormat::Json | OutputFormat::StreamJson => {
                    match verbose_out {
                        Some(VerboseOutput::Json(mut events)) => {
                            events.push(serde_json::to_value(&result)?);
                            println!("{}", serde_json::to_string(&events)?);
                        }
                        _ => println!("{}", serde_json::to_string(&result)?),
                    }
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
        println!("{}", serde_json::to_string(&result)?);
    }
    outcome
}

#[cfg(test)]
mod tests;
