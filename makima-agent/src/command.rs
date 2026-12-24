use std::{
    any::Any,
    collections::HashMap,
    fs,
    path::{Path, PathBuf},
    sync::Arc,
};

use makima_commands::{
    AgentTurn, ArgumentValue, BUILTIN_COMMANDS, BuiltinOperation, CancellationToken,
    CommandAttachment, CommandBehavior, CommandCompletion, CommandContent, CommandError,
    CommandFuture, CommandHost, CommandInvocation, CommandOutcome, CommandRegistry,
    CompletionContext, CompletionError, CompletionItem, FrontendFeedback, HostContextRequest,
    HostContextResponse, HostRequest, HostResponse, ModelName, ModelSelectionPatch, Producer,
    ProducerPrecedence, Registration, RegistrationError, TargetCapabilities, TargetCapability,
    resolve_path,
};
use makima_config::ProjectConfig;
use makima_config::locations::{CLAUDE_COMMANDS_DIR, COMMANDS_DIR, PROJECT_DIR};
use makima_domain::ModelPolicy;
use makima_match::{MatchCandidate, Resolution, fuzzy_resolve, fuzzy_resolve_candidates};
use makima_providers::{ImageMediaType, ImageSource, ModelId, ProviderRegistry};

use crate::config_change::ConfigChangeError;
use crate::headless::InteractiveControlSender;
use crate::session::coordinator::SessionCoordinatorHandle;
use crate::session::options::{FAST_OPTION_ID, WORKFLOW_OPTION_ID, YOLO_OPTION_ID};
use crate::{AgentActorHandle, AgentInput, McpPromptRef};
use makima_storage::checkpoint::{CheckpointClaim, CheckpointPublication};
use serde::Deserialize;
use tracing::{debug, warn};

const ARGUMENTS_PLACEHOLDER: &str = "$ARGUMENTS";
const STANDARD_COMMANDS_ALREADY_REGISTERED: &str = "standard commands are already registered";
const LOCAL_COMMAND_ATTACHMENTS: &str = "local commands cannot include non-text content";
pub const NONINTERACTIVE_MODEL_USAGE: &str =
    "Usage: /model [model] [thinking=value] [fast=true|false]";
pub const FAST_UNSUPPORTED: &str = "Fast mode is unsupported by the current model";
pub const CONTEXT_RELOADED: &str = "Recorded context reloaded";
pub const SESSION_RESET_UNSUPPORTED: &str = "this frontend cannot replace the session";

pub fn command_images(attachments: &[CommandAttachment]) -> Result<Vec<ImageSource>, String> {
    attachments
        .iter()
        .map(|attachment| {
            let media_type =
                ImageMediaType::from_mime(&attachment.media_type).ok_or_else(|| {
                    format!(
                        "unsupported command attachment media type: {}",
                        attachment.media_type
                    )
                })?;
            Ok(ImageSource::new(media_type, Arc::clone(&attachment.data)))
        })
        .collect()
}

/// The turn a command asked for, as the actor admits it.
pub fn command_input(turn: AgentTurn) -> Result<AgentInput, String> {
    let mut input = AgentInput::new(
        turn.content.text.to_string(),
        command_images(&turn.content.attachments)?,
    );
    input.prompt = turn.prompt.map(|prompt| {
        Box::new(McpPromptRef {
            qualified_name: prompt.qualified_name.to_string(),
            arguments: prompt
                .arguments
                .iter()
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect(),
        })
    });
    Ok(input)
}

pub fn portable_capabilities() -> TargetCapabilities {
    TargetCapabilities::from_slice(&[
        TargetCapability::AgentTurns,
        TargetCapability::ModelSelection,
        TargetCapability::HistoryCompaction,
        TargetCapability::WorkingDirectory,
        TargetCapability::PermissionToggles,
        TargetCapability::ConfigToggles,
    ])
}

/// Session command capabilities for frontends that handle replacement or return guidance.
pub fn session_capabilities() -> TargetCapabilities {
    portable_capabilities().union(TargetCapabilities::from_slice(&[
        TargetCapability::SessionReplacement,
        TargetCapability::ReloadContext,
    ]))
}

pub struct SessionCommandHost {
    coordinator: SessionCoordinatorHandle,
    providers: Arc<ProviderRegistry>,
    reset_session_guidance: Option<Arc<str>>,
    admission: Option<Arc<dyn Any + Send + Sync>>,
}

impl SessionCommandHost {
    pub fn new(
        _control_tx: InteractiveControlSender,
        coordinator: SessionCoordinatorHandle,
        providers: Arc<ProviderRegistry>,
    ) -> Self {
        Self {
            coordinator,
            providers,
            reset_session_guidance: None,
            admission: None,
        }
    }

    /// Pins every command this host runs to {admission}, such as the root it
    /// serves.
    pub fn with_admission_context(mut self, admission: impl Any + Send + Sync) -> Self {
        self.admission = Some(Arc::new(admission));
        self
    }

    pub fn with_reset_session_guidance(mut self, guidance: impl Into<Arc<str>>) -> Self {
        self.reset_session_guidance = Some(guidance.into());
        self
    }

    /// Runs session-only effects without resolving a durable agent reference.
    /// Agent-local config operations belong to the caller's pinned config FIFO.
    pub fn request_for_actor(
        &self,
        request: HostRequest,
        actor: AgentActorHandle,
        validate: impl Fn() -> Result<(), ConfigChangeError> + Send + Sync + 'static,
        publication: CheckpointPublication,
        claim: CheckpointClaim,
    ) -> CommandFuture<Result<HostResponse, CommandError>> {
        if let Err(error) = validate() {
            return Box::pin(async move { Err(producer_error(error)) });
        }
        match request {
            HostRequest::Builtin(BuiltinOperation::ResetSession) => {
                let response = self.reset_response();
                Box::pin(async move {
                    validate().map_err(producer_error)?;
                    response
                })
            }
            HostRequest::Builtin(BuiltinOperation::ToggleYolo) => {
                let coordinator = self.coordinator.clone();
                Box::pin(async move {
                    coordinator
                        .toggle_yolo_for_actor_with_claim(actor, validate, publication, claim)
                        .await
                        .map_err(producer_error)?;
                    Ok(HostResponse::Completed)
                })
            }
            HostRequest::Builtin(BuiltinOperation::ReloadContext) => {
                let ticket = self.coordinator.reserve_context_reload_for_actor(
                    actor,
                    validate,
                    publication,
                    claim,
                );
                Box::pin(async move {
                    ticket
                        .map_err(producer_error)?
                        .commit()
                        .await
                        .map_err(producer_error)?;
                    Ok(HostResponse::Completed)
                })
            }
            request @ (HostRequest::Context(_)
            | HostRequest::Builtin(
                BuiltinOperation::Compact(_) | BuiltinOperation::QuickQuestion { .. },
            )) => self.request(request),
            HostRequest::Builtin(operation) => Box::pin(async move {
                Err(CommandError::Producer(Arc::from(format!(
                    "unsupported builtin operation: {operation:?}"
                ))))
            }),
        }
    }

    fn toggle_option(&self, id: &'static str) -> CommandFuture<Result<HostResponse, CommandError>> {
        let coordinator = self.coordinator.clone();
        Box::pin(async move {
            coordinator
                .toggle_boolean_option(id)
                .await
                .map_err(producer_error)?;
            Ok(HostResponse::Completed)
        })
    }

    fn reset_response(&self) -> Result<HostResponse, CommandError> {
        self.reset_session_guidance
            .clone()
            .map(|guidance| HostResponse::FrontendFeedback(FrontendFeedback::Text(guidance)))
            .ok_or_else(|| producer_error(SESSION_RESET_UNSUPPORTED))
    }
}

impl makima_commands::CommandHost for SessionCommandHost {
    fn admission_context(&self) -> Option<Arc<dyn Any + Send + Sync>> {
        self.admission.clone()
    }

    fn request(&self, request: HostRequest) -> CommandFuture<Result<HostResponse, CommandError>> {
        let read = self.coordinator.read();
        let operation = match request {
            HostRequest::Context(context) => {
                let response = match context {
                    HostContextRequest::Models => {
                        models_response(&self.providers, read.model_policy())
                    }
                    HostContextRequest::ThemeNames => HostContextResponse::Unavailable,
                    HostContextRequest::WorkingDirectory => {
                        read.cwd().map_or(HostContextResponse::Unavailable, |cwd| {
                            HostContextResponse::WorkingDirectory(cwd)
                        })
                    }
                    HostContextRequest::FastModeSupported => {
                        HostContextResponse::FastModeSupported(read.model().is_some_and(|model| {
                            self.providers
                                .model(&model)
                                .is_ok_and(|model| model.supports_fast() || model.fast_pending())
                        }))
                    }
                    HostContextRequest::SessionId => {
                        HostContextResponse::SessionId(Arc::from(read.session_id().to_string()))
                    }
                };
                return Box::pin(async move { Ok(HostResponse::Context(response)) });
            }
            HostRequest::Builtin(operation) => operation,
        };
        let coordinator = self.coordinator.clone();
        match operation {
            BuiltinOperation::Compact(instructions) => {
                Box::pin(async move { Ok(HostResponse::ManualCompaction(instructions)) })
            }
            BuiltinOperation::ResetSession => {
                let response = self.reset_response();
                Box::pin(async move { response })
            }
            BuiltinOperation::ToggleYolo => self.toggle_option(YOLO_OPTION_ID),
            BuiltinOperation::ToggleFast => self.toggle_option(FAST_OPTION_ID),
            BuiltinOperation::ToggleWorkflow => self.toggle_option(WORKFLOW_OPTION_ID),
            BuiltinOperation::ReloadContext => Box::pin(async move {
                coordinator.reload_context().await.map_err(producer_error)?;
                Ok(HostResponse::Completed)
            }),
            BuiltinOperation::ChangeDirectory { path } => Box::pin(async move {
                let canonical = coordinator
                    .change_directory(path)
                    .await
                    .map_err(producer_error)?;
                Ok(HostResponse::FrontendFeedback(
                    FrontendFeedback::WorkingDirectory(canonical),
                ))
            }),
            BuiltinOperation::SelectModel(selection) => Box::pin(async move {
                coordinator
                    .set_model(selection)
                    .await
                    .map_err(producer_error)?;
                Ok(HostResponse::Completed)
            }),
            BuiltinOperation::SetModel { model } => Box::pin(async move {
                coordinator
                    .set_model(ModelSelectionPatch::from(model))
                    .await
                    .map_err(producer_error)?;
                Ok(HostResponse::Completed)
            }),
            BuiltinOperation::QuickQuestion {
                question,
                attachments,
            } => Box::pin(async move {
                Ok(HostResponse::IsolatedTurn(makima_commands::IsolatedTurn {
                    content: CommandContent {
                        text: question,
                        attachments,
                    },
                }))
            }),
            operation => Box::pin(async move {
                Err(CommandError::Producer(Arc::from(format!(
                    "unsupported builtin operation: {operation:?}"
                ))))
            }),
        }
    }
}

fn producer_error(error: impl std::fmt::Display) -> CommandError {
    CommandError::Producer(Arc::from(error.to_string()))
}

#[derive(Debug, Default, Deserialize)]
struct Frontmatter {
    name: Option<String>,
    description: Option<String>,
    #[serde(rename = "argument-hint")]
    argument_hint: Option<String>,
}

pub(crate) fn find_project_ancestor_dirs(cwd: &Path) -> impl Iterator<Item = PathBuf> {
    let mut current = Some(cwd.to_path_buf());

    std::iter::from_fn(move || {
        let dir = current.take()?;
        if !dir.join(".git").exists() {
            current = dir.parent().map(Path::to_path_buf);
        }
        Some(dir)
    })
}

/// Broken YAML is reported and leaves the defaults, so the command still
/// runs with its body.
fn parse_frontmatter<'a>(content: &'a str, path: &Path) -> (Frontmatter, &'a str) {
    let content = content.trim_start();

    let Some(rest) = content.strip_prefix("---") else {
        return (Frontmatter::default(), content);
    };

    let Some(end) = rest.find("\n---") else {
        return (Frontmatter::default(), content);
    };

    let yaml = &rest[1..end + 1];
    let body = rest[end + 4..].trim();

    let fm = serde_saphyr::from_str(yaml).unwrap_or_else(|error| {
        warn!(path = %path.display(), %error, "command frontmatter ignored");
        Frontmatter::default()
    });
    (fm, body)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommandScope {
    Project,
    User,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CustomCommand {
    pub name: String,
    pub description: String,
    pub content: String,
    pub scope: CommandScope,
    pub accepts_args: bool,
    pub argument_hint: Option<String>,
}

#[derive(Clone)]
struct CustomCommandBehavior {
    command: CustomCommand,
}

impl CommandBehavior for CustomCommandBehavior {
    fn execute(
        &self,
        invocation: CommandInvocation,
    ) -> CommandFuture<Result<CommandOutcome, CommandError>> {
        let content = CommandContent {
            text: Arc::from(self.command.render(&invocation.arguments)),
            attachments: invocation.content.attachments.clone(),
        };
        Box::pin(async move {
            Ok(CommandOutcome::AgentTurn(AgentTurn {
                content,
                prompt: None,
            }))
        })
    }
}

struct BuiltinBehavior {
    id: makima_commands::BuiltinId,
}

async fn host_context(
    invocation: &CommandInvocation,
    request: HostContextRequest,
) -> Result<HostContextResponse, CommandError> {
    match invocation
        .host_request(HostRequest::Context(request))
        .await?
    {
        HostResponse::Context(response) => Ok(response),
        response => Err(CommandError::Producer(Arc::from(format!(
            "invalid host context response: {response:?}"
        )))),
    }
}

fn parsed_argument<T>(
    invocation: &CommandInvocation,
    name: &str,
    extract: impl FnOnce(&ArgumentValue) -> Option<T>,
) -> Result<Option<T>, CommandError> {
    invocation
        .parsed_arguments
        .as_ref()
        .and_then(|arguments| arguments.get(name))
        .map(|value| {
            extract(value).ok_or_else(|| {
                CommandError::Producer(Arc::from(format!(
                    "invalid builtin argument type for {name}"
                )))
            })
        })
        .transpose()
}

/// The answer to [`HostContextRequest::Models`].
pub fn models_response(providers: &ProviderRegistry, policy: &ModelPolicy) -> HostContextResponse {
    HostContextResponse::Models {
        listed: providers.listed_models(policy).into(),
        unlisted: providers.unlisted_ids(policy).into(),
        uncertain: providers.uncertain_providers(policy).into(),
    }
}

/// Resolves the text a `/model` argument names by fuzzy matching it against
/// `listed`, as the user reads them. An `unlisted` id counts when the text is
/// that whole id, or when nothing listed matches. When none matches, the error
/// also gives the `uncertain` providers, one of which may have the model.
pub fn resolve_model(
    argument: &str,
    listed: &[ModelId],
    unlisted: &[ModelId],
    uncertain: &[String],
) -> Result<ModelId, CommandError> {
    let whole: Vec<ModelId> = unlisted
        .iter()
        .filter(|model| *model.id == *argument)
        .cloned()
        .collect();
    for models in [&whole, listed, unlisted] {
        match match_model(argument, models) {
            Resolution::Unique(index) => return Ok(models[index].clone()),
            Resolution::NoMatch => {}
            Resolution::Ambiguous => {
                return Err(CommandError::Producer(Arc::from(format!(
                    "ambiguous model: {argument}"
                ))));
            }
        }
    }
    let reason = if uncertain.is_empty() {
        String::new()
    } else {
        format!(" ({})", uncertain.join("; "))
    };
    Err(CommandError::Producer(Arc::from(format!(
        "no model matches: {argument}{reason}"
    ))))
}

fn match_model(argument: &str, models: &[ModelId]) -> Resolution {
    let labels: Vec<String> = models.iter().map(ToString::to_string).collect();
    let candidates = models
        .iter()
        .zip(&labels)
        .map(|(model, label)| MatchCandidate {
            value: label,
            fields: vec![label, &model.provider, &model.id],
        })
        .collect::<Vec<_>>();
    fuzzy_resolve_candidates(argument, &candidates)
}

impl CommandBehavior for BuiltinBehavior {
    fn execute(
        &self,
        invocation: CommandInvocation,
    ) -> CommandFuture<Result<CommandOutcome, CommandError>> {
        if self.id != makima_commands::BuiltinId::Btw && !invocation.content.attachments.is_empty()
        {
            return Box::pin(async {
                Err(CommandError::Producer(Arc::from(LOCAL_COMMAND_ATTACHMENTS)))
            });
        }
        let arguments = invocation.arguments.trim().to_owned();
        let theme = parsed_argument(&invocation, "theme", |value| match value {
            ArgumentValue::String(value) => Some(Arc::clone(value)),
            _ => None,
        });
        let directory = parsed_argument(&invocation, "path", |value| match value {
            ArgumentValue::Directory(path) => Some(path.clone()),
            _ => None,
        });
        let model = parsed_argument(&invocation, "model", |value| match value {
            ArgumentValue::Model(query) => Some(query.clone()),
            _ => None,
        });
        let id = self.id;
        Box::pin(async move {
            let operation = match id {
                makima_commands::BuiltinId::Tasks => BuiltinOperation::OpenTasks,
                makima_commands::BuiltinId::Compact => {
                    let instructions = (!arguments.is_empty()).then_some(arguments);
                    BuiltinOperation::Compact(instructions)
                }
                makima_commands::BuiltinId::New => BuiltinOperation::ResetSession,
                makima_commands::BuiltinId::Help => BuiltinOperation::ToggleHelp,
                makima_commands::BuiltinId::Queue => BuiltinOperation::FocusQueue,
                makima_commands::BuiltinId::Model if arguments.is_empty() => {
                    if !invocation.target_supports(TargetCapability::InteractiveUi) {
                        return Err(CommandError::Producer(Arc::from(
                            NONINTERACTIVE_MODEL_USAGE,
                        )));
                    }
                    BuiltinOperation::OpenModelPicker
                }
                makima_commands::BuiltinId::Model => {
                    let query = model?.unwrap_or_default();
                    let model = match query.model {
                        Some(ModelName::Id(model)) => Some(model),
                        Some(ModelName::Query { query }) => {
                            let HostContextResponse::Models {
                                listed,
                                unlisted,
                                uncertain,
                            } = host_context(&invocation, HostContextRequest::Models).await?
                            else {
                                return Err(CommandError::Producer(Arc::from(
                                    "model resolution is unavailable",
                                )));
                            };
                            Some(resolve_model(&query, &listed, &unlisted, &uncertain)?)
                        }
                        None => None,
                    };
                    match model {
                        Some(model) if query.settings.is_empty() => {
                            BuiltinOperation::SetModel { model }
                        }
                        model => BuiltinOperation::SelectModel(ModelSelectionPatch {
                            model: model.map(Into::into).unwrap_or_default(),
                            settings: query.settings,
                        }),
                    }
                }
                makima_commands::BuiltinId::Theme if theme.as_ref().is_ok_and(Option::is_none) => {
                    BuiltinOperation::OpenThemePicker
                }
                makima_commands::BuiltinId::Theme => {
                    let theme = theme?.ok_or_else(|| {
                        CommandError::Producer(Arc::from("theme argument is unavailable"))
                    })?;
                    let HostContextResponse::Values(names) =
                        host_context(&invocation, HostContextRequest::ThemeNames).await?
                    else {
                        return Err(CommandError::Producer(Arc::from(
                            "theme resolution is unavailable",
                        )));
                    };
                    let Resolution::Unique(index) = fuzzy_resolve(&theme, &names) else {
                        return Err(CommandError::Producer(Arc::from(format!(
                            "theme is unknown or ambiguous: {theme}"
                        ))));
                    };
                    BuiltinOperation::SetTheme {
                        name: Arc::clone(&names[index]),
                    }
                }
                makima_commands::BuiltinId::Mcp => BuiltinOperation::OpenMcpPicker,
                makima_commands::BuiltinId::Login => BuiltinOperation::OpenLoginPicker,
                makima_commands::BuiltinId::Cd => {
                    let HostContextResponse::WorkingDirectory(cwd) =
                        host_context(&invocation, HostContextRequest::WorkingDirectory).await?
                    else {
                        return Err(CommandError::Producer(Arc::from(
                            "working-directory resolution is unavailable",
                        )));
                    };
                    let path = directory?
                        .map(|path| {
                            resolve_path(
                                &cwd,
                                makima_storage::paths::home().as_deref(),
                                &path.to_string_lossy(),
                            )
                        })
                        .transpose()
                        .map_err(|error| {
                            CommandError::Producer(Arc::from(format!(
                                "argument path (directory): {error}"
                            )))
                        })?
                        .unwrap_or_else(|| makima_storage::paths::home().unwrap_or_default());
                    BuiltinOperation::ChangeDirectory { path }
                }
                makima_commands::BuiltinId::Btw => BuiltinOperation::QuickQuestion {
                    question: Arc::from(arguments),
                    attachments: invocation.content.attachments.clone(),
                },
                makima_commands::BuiltinId::Yolo => BuiltinOperation::ToggleYolo,
                makima_commands::BuiltinId::Fast => {
                    let HostContextResponse::FastModeSupported(true) =
                        host_context(&invocation, HostContextRequest::FastModeSupported).await?
                    else {
                        return Err(CommandError::Producer(Arc::from(FAST_UNSUPPORTED)));
                    };
                    BuiltinOperation::ToggleFast
                }
                makima_commands::BuiltinId::Workflow => BuiltinOperation::ToggleWorkflow,
                makima_commands::BuiltinId::Exit => BuiltinOperation::Exit,
                makima_commands::BuiltinId::Reload => BuiltinOperation::Reload,
                makima_commands::BuiltinId::ReloadContext => BuiltinOperation::ReloadContext,
                makima_commands::BuiltinId::Trust => BuiltinOperation::Trust,
            };
            match invocation
                .host_request(HostRequest::Builtin(operation))
                .await?
            {
                HostResponse::Completed => Ok(CommandOutcome::Completed),
                HostResponse::AgentTurn(turn) => Ok(CommandOutcome::AgentTurn(turn)),
                HostResponse::IsolatedTurn(turn) => Ok(CommandOutcome::IsolatedTurn(turn)),
                HostResponse::ManualCompaction(instructions) => {
                    Ok(CommandOutcome::ManualCompaction(instructions))
                }
                HostResponse::FrontendFeedback(feedback) => {
                    Ok(CommandOutcome::FrontendFeedback(feedback))
                }
                HostResponse::Context(_) => Err(CommandError::Producer(Arc::from(
                    "invalid builtin host response",
                ))),
            }
        })
    }
}

struct EmptyCompletion;

impl CommandCompletion for EmptyCompletion {
    fn complete(
        &self,
        _context: CompletionContext,
        _cancellation: CancellationToken,
    ) -> CommandFuture<Result<Vec<CompletionItem>, CompletionError>> {
        Box::pin(async { Ok(Vec::new()) })
    }
}

#[derive(Default)]
pub struct StandardCompletions {
    pub model: Option<Arc<dyn CommandCompletion>>,
    pub theme: Option<Arc<dyn CommandCompletion>>,
}

pub struct StandardCommands {
    builtin: Producer,
    application: Producer,
    registry: CommandRegistry,
}

impl Drop for StandardCommands {
    fn drop(&mut self) {
        self.builtin.remove();
        self.application.remove();
        self.registry.release_standard_commands();
    }
}

impl StandardCommands {
    pub fn register(
        registry: &CommandRegistry,
        commands: &[CustomCommand],
        completions: StandardCompletions,
    ) -> Result<Self, CommandError> {
        if !registry.claim_standard_commands() {
            return Err(CommandError::Producer(Arc::from(
                STANDARD_COMMANDS_ALREADY_REGISTERED,
            )));
        }
        let builtin = registry.create_producer(ProducerPrecedence::Builtin);
        builtin
            .replace(
                BUILTIN_COMMANDS
                    .iter()
                    .map(|command| {
                        let spec = command.spec();
                        let argument_completions = command
                            .argument_completions
                            .iter()
                            .map(|completion| {
                                completion
                                    .as_ref()
                                    .and_then(|completion| match completion.key {
                                        makima_commands::CompletionKey::Model => {
                                            completions.model.clone().or_else(|| {
                                                Some(Arc::new(EmptyCompletion)
                                                    as Arc<dyn CommandCompletion>)
                                            })
                                        }
                                        makima_commands::CompletionKey::Theme => {
                                            completions.theme.clone().or_else(|| {
                                                Some(Arc::new(EmptyCompletion)
                                                    as Arc<dyn CommandCompletion>)
                                            })
                                        }
                                    })
                            })
                            .collect();
                        Registration {
                            spec,
                            behavior: Arc::new(BuiltinBehavior { id: command.id }),
                            argument_completions,
                        }
                    })
                    .collect(),
            )
            .inspect_err(|_| registry.release_standard_commands())
            .map_err(registration_error)?;
        let application = registry.create_producer(ProducerPrecedence::Application);
        if let Err(error) = register_commands(&application, commands) {
            builtin.remove();
            registry.release_standard_commands();
            return Err(registration_error(error));
        }
        Ok(Self {
            builtin,
            application,
            registry: registry.clone(),
        })
    }
}

fn registration_error(error: RegistrationError) -> CommandError {
    CommandError::Producer(Arc::from(error.to_string()))
}

pub fn register_commands(
    producer: &Producer,
    commands: &[CustomCommand],
) -> Result<(), RegistrationError> {
    producer.replace(
        commands
            .iter()
            .cloned()
            .map(|command| Registration {
                spec: makima_commands::CommandSpec {
                    name: Arc::from(command.display_name()),
                    aliases: Arc::from([]),
                    arguments: if command.has_args() {
                        makima_commands::CommandArguments::raw(false)
                    } else {
                        makima_commands::CommandArguments::Positional(Arc::from([]))
                    },
                    docs: makima_commands::CommandDocs {
                        summary: Arc::from(command.description.clone()),
                        argument_hint: command.argument_hint.clone().map(Arc::from),
                    },
                    required_capabilities: Default::default(),
                },
                behavior: Arc::new(CustomCommandBehavior { command }),
                argument_completions: Vec::new(),
            })
            .collect(),
    )
}

impl CustomCommand {
    pub fn display_name(&self) -> String {
        let prefix = match self.scope {
            CommandScope::Project => "/project",
            CommandScope::User => "/user",
        };
        format!("{prefix}:{}", self.name)
    }

    pub fn has_args(&self) -> bool {
        self.accepts_args
    }

    pub fn render(&self, args: &str) -> String {
        self.content.replace(ARGUMENTS_PLACEHOLDER, args)
    }
}

/// Commands from the user's dirs and the project's, leaving out
/// `.makima/commands` when {project} is ignored.
pub fn discover_commands(cwd: &Path, project: &ProjectConfig) -> Vec<CustomCommand> {
    discover_commands_inner(
        cwd,
        makima_storage::paths::home().as_deref(),
        makima_storage::paths::config_dir().ok().as_deref(),
        project.is_ignored(),
    )
}

fn discover_commands_inner(
    cwd: &Path,
    home: Option<&Path>,
    global_config: Option<&Path>,
    ignore_project: bool,
) -> Vec<CustomCommand> {
    let mut commands: HashMap<String, CustomCommand> = HashMap::new();

    if let Some(dir) = global_config {
        scan_command_dir(&dir.join(COMMANDS_DIR), CommandScope::User, &mut commands);
    }
    if let Some(home) = home {
        scan_command_dir(
            &home.join(CLAUDE_COMMANDS_DIR),
            CommandScope::User,
            &mut commands,
        );
    }

    for dir in find_project_ancestor_dirs(cwd) {
        if !ignore_project {
            scan_command_dir(
                &dir.join(PROJECT_DIR).join(COMMANDS_DIR),
                CommandScope::Project,
                &mut commands,
            );
        }
        scan_command_dir(
            &dir.join(CLAUDE_COMMANDS_DIR),
            CommandScope::Project,
            &mut commands,
        );
    }

    let mut result: Vec<_> = commands.into_values().collect();
    result.sort_by(|a, b| a.name.cmp(&b.name));
    debug!(count = result.len(), "commands discovered");
    result
}

fn scan_command_dir(
    dir: &Path,
    scope: CommandScope,
    commands: &mut HashMap<String, CustomCommand>,
) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };

    for entry in entries.flatten() {
        let path = entry.path();
        let Some(ext) = path.extension() else {
            continue;
        };
        if ext != "md" {
            continue;
        }
        if let Ok(content) = fs::read_to_string(&path)
            && let Some(cmd) = parse_command(&content, &path, scope.clone())
            && let Some(existing) = commands.insert(cmd.name.clone(), cmd)
        {
            debug!(
                command = existing.name,
                path = ?path,
                "command overridden by later priority"
            );
        }
    }
}

fn parse_command(content: &str, path: &Path, scope: CommandScope) -> Option<CustomCommand> {
    let name_from_file = path.file_stem()?.to_string_lossy().into_owned();
    let (fm, body) = parse_frontmatter(content, path);

    if body.is_empty() {
        let name = fm.name.as_deref().unwrap_or(&name_from_file);
        warn!(command = name, path = ?path, "command file has no content, skipping");
        return None;
    }

    let accepts_args = fm.argument_hint.is_some() || body.contains(ARGUMENTS_PLACEHOLDER);

    Some(CustomCommand {
        name: fm.name.unwrap_or(name_from_file),
        description: fm.description.unwrap_or_default(),
        content: body.to_string(),
        scope,
        accepts_args,
        argument_hint: fm.argument_hint,
    })
}

#[cfg(test)]
mod tests;
