use makima_domain::LockExt;
use std::any::Any;
use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;

use thiserror::Error;

use crate::arguments::{ArgumentParseError, ParsedArguments};
use crate::completion::CommandCompletion;
use crate::registry::{
    CommandRegistry, RegistrationRecord, TargetHandle, normalize, target_record,
};
use crate::spec::{
    BuiltinOperation, CommandFuture, CommandId, CommandSpec, HostContextRequest,
    HostContextResponse, InvocationTargetId, MAX_COMMAND_DEPTH, ProducerId, RegistryId,
    TargetCapabilities, TargetCapability,
};

impl fmt::Debug for InputDispatch {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::LiteralInput(content) => formatter
                .debug_tuple("LiteralInput")
                .field(content)
                .finish(),
            Self::Dispatched(outcome) => {
                formatter.debug_tuple("Dispatched").field(outcome).finish()
            }
        }
    }
}

pub enum InputDispatch {
    LiteralInput(CommandContent),
    Dispatched(CommandOutcome),
}

impl CommandRegistry {
    pub fn dispatch_input(
        &self,
        target: &TargetHandle,
        content: CommandContent,
    ) -> CommandFuture<InputDispatch> {
        self.dispatch_input_at(target.clone(), content, 0)
    }

    pub fn dispatch_input_with_admission(
        &self,
        target: &TargetHandle,
        content: CommandContent,
        admission: Arc<dyn Any + Send + Sync>,
    ) -> CommandFuture<InputDispatch> {
        self.dispatch_input_at_with_admission(target.clone(), content, 0, Some(Some(admission)))
    }

    pub(super) fn dispatch_input_at(
        &self,
        target: TargetHandle,
        content: CommandContent,
        depth: usize,
    ) -> CommandFuture<InputDispatch> {
        self.dispatch_input_at_with_admission(target, content, depth, None)
    }

    fn dispatch_input_at_with_admission(
        &self,
        target: TargetHandle,
        content: CommandContent,
        depth: usize,
        admission: Option<Option<Arc<dyn Any + Send + Sync>>>,
    ) -> CommandFuture<InputDispatch> {
        let class = classify_input(&content.text);
        if let SlashClass::EscapedLiteral(literal) = class {
            let attachments = content.attachments.clone();
            let text = Arc::from(literal);
            return Box::pin(async move {
                InputDispatch::LiteralInput(CommandContent { text, attachments })
            });
        }
        let resolved = match self.resolve_input_for(&target, &content.text) {
            Ok(resolved) => resolved,
            Err(ResolutionError::StaleTarget) => {
                return Box::pin(async move {
                    InputDispatch::Dispatched(CommandOutcome::Failed(CommandError::StaleTarget))
                });
            }
            Err(ResolutionError::UnknownCommand(name))
                if matches!(class, SlashClass::Command(_)) =>
            {
                return Box::pin(async move {
                    InputDispatch::Dispatched(CommandOutcome::Failed(CommandError::UnknownCommand(
                        name,
                    )))
                });
            }
            Err(ResolutionError::UnknownCommand(_)) => {
                return Box::pin(async move { InputDispatch::LiteralInput(content) });
            }
        };
        let dispatched = self.dispatch_resolved(
            resolved.command,
            resolved.arguments,
            content,
            target,
            depth,
            admission,
        );
        Box::pin(async move { InputDispatch::Dispatched(dispatched.await) })
    }

    pub fn dispatch_command(
        &self,
        target: &TargetHandle,
        command: ResolvedCommand,
        arguments: Arc<str>,
        content: CommandContent,
    ) -> CommandFuture<CommandOutcome> {
        self.dispatch_command_with_depth(target, command, arguments, content, 0)
    }

    pub fn dispatch_command_with_depth(
        &self,
        target: &TargetHandle,
        command: ResolvedCommand,
        arguments: Arc<str>,
        content: CommandContent,
        depth: usize,
    ) -> CommandFuture<CommandOutcome> {
        self.dispatch_resolved(command, arguments, content, target.clone(), depth, None)
    }

    /// Dispatches with an admission the caller pinned earlier, instead of
    /// the target's current one.
    pub fn dispatch_command_with_admission(
        &self,
        target: &TargetHandle,
        command: ResolvedCommand,
        arguments: Arc<str>,
        content: CommandContent,
        depth: usize,
        admission: Arc<dyn Any + Send + Sync>,
    ) -> CommandFuture<CommandOutcome> {
        self.dispatch_resolved(
            command,
            arguments,
            content,
            target.clone(),
            depth,
            Some(Some(admission)),
        )
    }

    fn dispatch_resolved(
        &self,
        command: ResolvedCommand,
        arguments: Arc<str>,
        content: CommandContent,
        target: TargetHandle,
        depth: usize,
        admission: Option<Option<Arc<dyn Any + Send + Sync>>>,
    ) -> CommandFuture<CommandOutcome> {
        let admission = admission.unwrap_or_else(|| {
            {
                let state = self.0.state.lock_unpoisoned();
                target_record(&state, self.0.id, &target).map(|record| Arc::clone(&record.host))
            }
            .and_then(|host| host.admission_context())
        });
        let registry = self.clone();
        Box::pin(async move {
            if depth > MAX_COMMAND_DEPTH {
                return CommandOutcome::Failed(CommandError::MaximumDepth);
            }
            let (capabilities, host) = {
                let state = registry.0.state.lock_unpoisoned();
                let Some(record) = target_record(&state, registry.0.id, &target) else {
                    return CommandOutcome::Failed(CommandError::StaleTarget);
                };
                (record.capabilities, Arc::clone(&record.host))
            };
            if command.registry_id != registry.0.id {
                return CommandOutcome::Failed(CommandError::StaleCommand);
            }
            {
                let state = registry.0.state.lock_unpoisoned();
                let Some(winner) = state.winners.get(&normalize(command.invoked_name())) else {
                    return CommandOutcome::Failed(CommandError::StaleCommand);
                };
                if winner.record.command_id != command.command_id() {
                    return CommandOutcome::Failed(CommandError::StaleCommand);
                }
            }
            if !capabilities.contains_all(command.spec().required_capabilities) {
                return CommandOutcome::Failed(CommandError::UnavailableCommand(Arc::clone(
                    &command.spec().name,
                )));
            }
            let parsed_arguments = match command.spec().arguments.parse_invocation(&arguments) {
                Ok(parsed) => parsed,
                Err(error) => {
                    return CommandOutcome::Failed(CommandError::TypedArguments {
                        command: Arc::clone(&command.spec().name),
                        error,
                    });
                }
            };
            let invocation = CommandInvocation {
                admission,
                command_id: command.command_id(),
                canonical_name: Arc::clone(&command.spec().name),
                invoked_name: Arc::clone(&command.invoked_name),
                arguments,
                parsed_arguments,
                content,
                depth,
                target,
                capabilities,
                host,
                dispatcher: InvocationDispatcher { registry },
            };
            match command.behavior().execute(invocation).await {
                Ok(outcome) => outcome,
                Err(error) => CommandOutcome::Failed(error),
            }
        })
    }
}
/// Lexical classification of user text: whether it is a command attempt,
/// an escaped literal, or plain prose. The only place the escape-strip value
/// is computed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SlashClass<'a> {
    /// Single-slash command attempt: `/foo` or ` /foo` (trimmed).
    Command(&'a str),
    /// `//foo` → literal `/foo`; `///foo` → literal `//foo`. Exactly one
    /// leading slash is stripped from the trimmed text.
    EscapedLiteral(&'a str),
    /// Not a command attempt.
    Plain,
}

pub fn classify_input(text: &str) -> SlashClass<'_> {
    let trimmed = text.trim_start();
    if trimmed.starts_with("//") {
        SlashClass::EscapedLiteral(&trimmed[1..])
    } else if trimmed.starts_with('/') {
        SlashClass::Command(trimmed)
    } else {
        SlashClass::Plain
    }
}

pub(super) struct ParsedInput<'a> {
    pub(super) name: &'a str,
    pub(super) arguments: &'a str,
}

impl<'a> ParsedInput<'a> {
    pub(super) fn parse(input: &'a str) -> Option<Self> {
        let trimmed = input.trim_start();
        let name_end = trimmed.find(char::is_whitespace).unwrap_or(trimmed.len());
        let name = &trimmed[..name_end];
        name.starts_with('/').then(|| Self {
            name,
            arguments: trimmed[name_end..].trim(),
        })
    }
}

#[derive(Clone)]
pub struct ResolvedInput {
    pub command: ResolvedCommand,
    pub arguments: Arc<str>,
}

#[derive(Clone)]
pub struct ResolvedCommand {
    pub(super) registry_id: RegistryId,
    pub(super) record: Arc<RegistrationRecord>,
    pub(super) invoked_name: Arc<str>,
}

impl ResolvedCommand {
    pub fn producer_id(&self) -> ProducerId {
        self.record.producer_id
    }

    pub fn command_id(&self) -> CommandId {
        self.record.command_id
    }

    pub fn spec(&self) -> &CommandSpec {
        &self.record.registration.spec
    }

    pub fn behavior(&self) -> Arc<dyn CommandBehavior> {
        Arc::clone(&self.record.registration.behavior)
    }

    pub fn argument_completions(&self) -> Vec<Option<Arc<dyn CommandCompletion>>> {
        self.record.registration.argument_completions.clone()
    }

    pub fn invoked_name(&self) -> &str {
        &self.invoked_name
    }
}

impl fmt::Debug for ResolvedCommand {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ResolvedCommand")
            .field("command_id", &self.record.command_id)
            .field("spec", &self.record.registration.spec)
            .field("invoked_name", &self.invoked_name)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandAttachment {
    pub media_type: Arc<str>,
    pub data: Arc<str>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CommandContent {
    pub text: Arc<str>,
    pub attachments: Arc<[CommandAttachment]>,
}

impl From<&str> for CommandContent {
    fn from(text: &str) -> Self {
        Self {
            text: Arc::from(text),
            attachments: Arc::from([]),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PromptReference {
    pub qualified_name: Arc<str>,
    pub arguments: Arc<[(Arc<str>, Arc<str>)]>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentTurn {
    pub content: CommandContent,
    pub prompt: Option<PromptReference>,
}

/// A command that runs beside the session's other work. Polling {reply}
/// starts it, dropping {reply} stops it, and it resolves to the text the
/// command answered with, if any.
pub struct BackgroundCommand {
    pub name: Arc<str>,
    pub arguments: Arc<str>,
    pub reply: CommandFuture<Result<Option<Arc<str>>, CommandError>>,
}

impl fmt::Debug for BackgroundCommand {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BackgroundCommand")
            .field("name", &self.name)
            .field("arguments", &self.arguments)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FrontendFeedback {
    WorkingDirectory(PathBuf),
    Text(Arc<str>),
}

impl fmt::Display for FrontendFeedback {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::WorkingDirectory(path) => {
                write!(formatter, "Working directory: {}", path.display())
            }
            Self::Text(text) => formatter.write_str(text),
        }
    }
}

#[derive(Debug)]
pub enum CommandOutcome {
    Completed,
    AgentTurn(AgentTurn),
    Background(BackgroundCommand),
    ManualCompaction(Option<String>),
    FrontendFeedback(FrontendFeedback),
    Failed(CommandError),
}

/// The outcome of a command that answered with {reply}.
impl From<Option<Arc<str>>> for CommandOutcome {
    fn from(reply: Option<Arc<str>>) -> Self {
        reply.map_or(Self::Completed, |text| {
            Self::FrontendFeedback(FrontendFeedback::Text(text))
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostRequest {
    Context(HostContextRequest),
    Builtin(BuiltinOperation),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostResponse {
    Context(HostContextResponse),
    Completed,
    AgentTurn(AgentTurn),
    ManualCompaction(Option<String>),
    FrontendFeedback(FrontendFeedback),
}

pub trait CommandHost: Send + Sync + 'static {
    fn admission_context(&self) -> Option<Arc<dyn Any + Send + Sync>> {
        None
    }
    fn request(&self, request: HostRequest) -> CommandFuture<Result<HostResponse, CommandError>>;

    fn request_with_admission(
        &self,
        request: HostRequest,
        _admission: Option<Arc<dyn Any + Send + Sync>>,
    ) -> CommandFuture<Result<HostResponse, CommandError>> {
        self.request(request)
    }
}

pub trait CommandBehavior: Send + Sync + 'static {
    fn execute(
        &self,
        invocation: CommandInvocation,
    ) -> CommandFuture<Result<CommandOutcome, CommandError>>;

    /// Whether the frontend wakes a dormant agent before it runs the command
    /// on it.
    fn wakes_agent(&self) -> bool {
        false
    }
}

#[derive(Clone)]
pub struct CommandInvocation {
    admission: Option<Arc<dyn Any + Send + Sync>>,
    pub command_id: CommandId,
    pub canonical_name: Arc<str>,
    pub invoked_name: Arc<str>,
    pub arguments: Arc<str>,
    pub parsed_arguments: Option<ParsedArguments>,
    pub content: CommandContent,
    pub depth: usize,
    target: TargetHandle,
    capabilities: TargetCapabilities,
    host: Arc<dyn CommandHost>,
    dispatcher: InvocationDispatcher,
}

impl CommandInvocation {
    pub fn admission_context<T: Any + Send + Sync>(&self) -> Option<&T> {
        self.admission.as_ref()?.downcast_ref()
    }
    pub fn host_request(
        &self,
        request: HostRequest,
    ) -> CommandFuture<Result<HostResponse, CommandError>> {
        self.host
            .request_with_admission(request, self.admission.clone())
    }

    pub fn dispatch(&self, content: CommandContent) -> CommandFuture<InputDispatch> {
        self.dispatcher.dispatch(
            self.target.clone(),
            content,
            self.depth + 1,
            self.admission.clone(),
        )
    }

    pub fn target_id(&self) -> InvocationTargetId {
        self.target.id()
    }

    pub fn target_supports(&self, capability: TargetCapability) -> bool {
        self.capabilities.contains(capability)
    }
}

impl fmt::Debug for CommandInvocation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CommandInvocation")
            .field("command_id", &self.command_id)
            .field("canonical_name", &self.canonical_name)
            .field("invoked_name", &self.invoked_name)
            .field("arguments", &self.arguments)
            .field("content", &self.content)
            .field("depth", &self.depth)
            .field("target_id", &self.target.id())
            .finish_non_exhaustive()
    }
}

#[derive(Clone)]
struct InvocationDispatcher {
    registry: CommandRegistry,
}

impl InvocationDispatcher {
    fn dispatch(
        &self,
        target: TargetHandle,
        content: CommandContent,
        depth: usize,
        admission: Option<Arc<dyn Any + Send + Sync>>,
    ) -> CommandFuture<InputDispatch> {
        self.registry
            .dispatch_input_at_with_admission(target, content, depth, Some(admission))
    }
}

#[derive(Debug, Clone, Error, PartialEq, Eq)]
pub enum RegistrationError {
    #[error("the producer is no longer registered")]
    StaleProducer,
    #[error("command name is invalid: {0}")]
    InvalidName(Arc<str>),
    #[error("command alias is invalid: {0}")]
    InvalidAlias(Arc<str>),
    #[error("invalid positional argument schema: {0}")]
    InvalidArgumentSchema(Arc<str>),
    #[error("optional positional argument precedes required argument: {0}")]
    InvalidArgumentOrder(Arc<str>),
    #[error("variadic argument must be last: {0}")]
    VariadicArgumentMustBeLast(Arc<str>),
    #[error("invalid enum choices for argument: {0}")]
    InvalidEnum(Arc<str>),
    #[error("duplicate command spelling: {0}")]
    DuplicateSpelling(Arc<str>),
}

#[derive(Debug, Clone, Error, PartialEq, Eq)]
pub enum ResolutionError {
    #[error("unknown command")]
    UnknownCommand(Arc<str>),
    #[error("the command target is stale")]
    StaleTarget,
}

#[derive(Debug, Clone, Error, PartialEq, Eq)]
pub enum CommandError {
    #[error("unknown command {0}")]
    UnknownCommand(Arc<str>),
    #[error("invalid typed arguments for {command}: {error}")]
    TypedArguments {
        command: Arc<str>,
        error: ArgumentParseError,
    },
    #[error("command is unavailable: {0}")]
    UnavailableCommand(Arc<str>),
    #[error("the resolved command is stale")]
    StaleCommand,
    #[error("the command target is stale")]
    StaleTarget,
    #[error("maximum command recursion depth exceeded")]
    MaximumDepth,
    #[error("command failed: {0}")]
    Producer(Arc<str>),
}
