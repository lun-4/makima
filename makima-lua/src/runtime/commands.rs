use super::plugins::LoadingPlugin;
use super::request::Request;

use crate::api::util::command::{
    ArgumentCompletion, CommandCompletionCallbacks, CommandGenerationMap, CommandHandlerMap,
};
use crate::coalesced_latest::CoalescedLatest;
use makima_agent::cancel::CancelToken;
use makima_commands::{
    BackgroundCommand, CommandBehavior, CommandCompletion, CommandDocs, CommandError,
    CommandFuture, CommandInvocation, CommandOutcome, CommandRegistry, CommandSpec,
    CompletionContext, CompletionError, CompletionItem, CompletionLifecycleEvent,
    CompletionSessionId, ParsedArgument, Producer, ProducerPrecedence, Registration,
    RegistrationError, TargetCapabilities, TargetCapability,
};
use makima_domain::LockExt;
use mlua::{Function, Lua, RegistryKey, Value as LuaValue};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

pub(super) const LUA_COMMAND_ATTACHMENTS: &str = "this command cannot include non-text content";
const LUA_HOST_STOPPED: &str = "Lua host stopped";

#[derive(Clone)]
pub struct CommandArgumentContext {
    pub command: Arc<str>,
    pub plugin: Arc<str>,
    pub args: String,
    pub arg: String,
    pub index: usize,
    pub mode: String,
    pub session: u64,
    pub generation: u64,
    pub command_generation: u64,
    pub argument_name: Option<Arc<str>>,
    pub argument_kind: Option<String>,
    pub preceding_arguments: Arc<[ParsedArgument]>,
}

pub(crate) struct CommandArgumentRequest {
    pub(crate) context: CommandArgumentContext,
    pub(crate) callbacks: Option<Arc<crate::api::util::command::CommandCompletionCallbacks>>,
    pub(crate) cancel: CancelToken,
    pub(crate) reply: flume::Sender<Vec<crate::api::util::command::CommandArgumentItem>>,
}

#[derive(Debug, Clone, Copy)]
pub enum CommandArgumentLifecycle {
    Highlight,
    Accept,
    Cancel,
}

/// Whether `pending` makes `this` stale for the coalescing lifecycle
/// channel. Highlights coalesce with each other, and a highlight overtaken
/// by a later accept or cancel is stale. Accepts are never superseded, and
/// cancels only coalesce with each other: both are terminal actions of
/// their own session, and an event that arrives after one belongs to a
/// newer session (the popup reopens after accept/close). Evicting an
/// Accept would silently drop its `on_accept` side effects, e.g. a splash
/// selection save.
pub(crate) fn lifecycle_superseded(
    this: &CommandArgumentLifecycleRequest,
    pending: &CommandArgumentLifecycleRequest,
) -> bool {
    if this.context.command != pending.context.command
        || this.context.plugin != pending.context.plugin
        || this.context.index != pending.context.index
        || this.context.session != pending.context.session
        || this.context.command_generation != pending.context.command_generation
    {
        return false;
    }
    match pending.event {
        CommandArgumentLifecycle::Highlight => {
            matches!(this.event, CommandArgumentLifecycle::Highlight)
        }
        CommandArgumentLifecycle::Accept => {
            matches!(this.event, CommandArgumentLifecycle::Highlight)
        }
        CommandArgumentLifecycle::Cancel => matches!(
            this.event,
            CommandArgumentLifecycle::Highlight | CommandArgumentLifecycle::Cancel
        ),
    }
}

pub(crate) struct CommandArgumentLifecycleRequest {
    pub(crate) context: CommandArgumentContext,
    pub(crate) callbacks: Option<Arc<crate::api::util::command::CommandCompletionCallbacks>>,
    pub(crate) event: CommandArgumentLifecycle,
    pub(crate) item: Option<crate::api::util::command::CommandArgumentItem>,
    pub(crate) cancel: CancelToken,
    pub(crate) _lifecycle_owner: Option<LifecycleOwner>,
}

pub(crate) struct LifecycleOwner {
    pub(super) _trigger: makima_agent::CancelTrigger,
}

#[derive(Clone)]
pub(crate) struct LuaCommandBehavior {
    pub(crate) plugin: Arc<str>,
    pub(crate) command: Arc<str>,
    pub(crate) generation: u64,
    pub(crate) images: bool,
    pub(crate) background: bool,
    pub(crate) wakes_agent: bool,
    pub(crate) tx: flume::Sender<Request>,
}

impl LuaCommandBehavior {
    /// Hands the handler to the Lua thread at once and resolves to its reply.
    fn run(
        &self,
        invocation: CommandInvocation,
        cancel: CancelToken,
    ) -> impl Future<Output = Result<Option<Arc<str>>, CommandError>> + use<> {
        let (completion, finished) = flume::bounded(1);
        let sent = self.tx.send(Request::ExecuteCommand {
            plugin: Arc::clone(&self.plugin),
            command: Arc::clone(&self.command),
            generation: self.generation,
            invocation,
            cancel,
            completion,
        });
        async move {
            let stopped = || CommandError::Producer(Arc::from(LUA_HOST_STOPPED));
            sent.map_err(|_| stopped())?;
            finished
                .recv_async()
                .await
                .map_err(|_| stopped())?
                .map(|reply| reply.map(Arc::from))
                .map_err(|error| CommandError::Producer(Arc::from(error)))
        }
    }
}

impl CommandBehavior for LuaCommandBehavior {
    fn wakes_agent(&self) -> bool {
        self.wakes_agent
    }

    fn execute(
        &self,
        invocation: CommandInvocation,
    ) -> CommandFuture<Result<CommandOutcome, CommandError>> {
        if !self.images && !invocation.content.attachments.is_empty() {
            return Box::pin(async {
                Err(CommandError::Producer(Arc::from(LUA_COMMAND_ATTACHMENTS)))
            });
        }
        if !self.background {
            let reply = self.run(invocation, CancelToken::none());
            return Box::pin(async { reply.await.map(CommandOutcome::from) });
        }
        let behavior = self.clone();
        let command = BackgroundCommand {
            name: Arc::clone(&invocation.canonical_name),
            arguments: Arc::clone(&invocation.arguments),
            reply: Box::pin(async move {
                let (_running, cancel) = CancelToken::new();
                behavior.run(invocation, cancel).await
            }),
        };
        Box::pin(async { Ok(CommandOutcome::Background(command)) })
    }
}

pub(super) struct LuaCommandCompletion {
    pub(super) plugin: Arc<str>,
    pub(super) command: Arc<str>,
    pub(super) argument_index: Option<usize>,
    pub(super) directory_navigation: bool,
    pub(super) callbacks: Option<Arc<CommandCompletionCallbacks>>,
    pub(super) command_generation: u64,
    pub(super) command_arguments: CoalescedLatest<CommandArgumentRequest>,
    pub(super) command_argument_lifecycle: CoalescedLatest<CommandArgumentLifecycleRequest>,
    pub(super) sessions: Mutex<HashMap<CompletionSessionId, LuaCompletionSession>>,
    pub(super) next_session_id: AtomicU64,
}

pub(super) struct LuaCompletionSession {
    pub(super) id: u64,
    pub(super) _trigger: makima_agent::CancelTrigger,
}

impl LuaCommandCompletion {
    pub(super) fn context(
        &self,
        context: &CompletionContext,
        trigger: makima_agent::CancelTrigger,
        terminal: bool,
    ) -> (CommandArgumentContext, Option<makima_agent::CancelTrigger>) {
        let mut sessions = self.sessions.lock_unpoisoned();
        let id = sessions
            .get(&context.session_id)
            .map(|session| session.id)
            .unwrap_or_else(|| self.next_session_id.fetch_add(1, Ordering::Relaxed));
        let request_trigger = if terminal {
            sessions.remove(&context.session_id);
            Some(trigger)
        } else {
            sessions.insert(
                context.session_id,
                LuaCompletionSession {
                    id,
                    _trigger: trigger,
                },
            );
            None
        };
        let context = CommandArgumentContext {
            command: Arc::clone(&self.command),
            plugin: Arc::clone(&self.plugin),
            args: context.arguments.to_string(),
            arg: context.argument.to_string(),
            index: context.argument_index,
            mode: context.mode.to_string(),
            session: id,
            generation: context.generation,
            command_generation: self.command_generation,
            argument_name: context.argument_name.clone(),
            argument_kind: context
                .argument_kind
                .as_ref()
                .map(|kind| kind.type_name().to_owned()),
            preceding_arguments: context.preceding_arguments.clone(),
        };
        (context, request_trigger)
    }
}

impl CommandCompletion for LuaCommandCompletion {
    fn complete(
        &self,
        context: CompletionContext,
        cancellation: makima_commands::CancellationToken,
    ) -> CommandFuture<Result<Vec<CompletionItem>, CompletionError>> {
        let (trigger, cancel) = CancelToken::new();
        if self
            .argument_index
            .is_some_and(|index| index != context.argument_index)
        {
            return Box::pin(async { Ok(Vec::new()) });
        }
        let (context, _) = self.context(&context, trigger, false);
        let (reply, rx) = flume::bounded(1);
        if !self.command_arguments.submit(CommandArgumentRequest {
            context,
            callbacks: self.callbacks.clone(),
            cancel: cancel.clone(),
            reply,
        }) {
            return Box::pin(async { Ok(Vec::new()) });
        }
        Box::pin(async move {
            let items = cancel.race(rx.recv_async()).await.ok().and_then(Result::ok);
            if cancellation.is_cancelled() {
                return Ok(Vec::new());
            }
            Ok(items
                .unwrap_or_default()
                .into_iter()
                .map(|item| CompletionItem {
                    label: Arc::from(item.label),
                    insertion: Arc::from(item.insertion),
                    description: item.description.map(Arc::from),
                })
                .collect())
        })
    }

    fn navigation(
        &self,
        _context: &CompletionContext,
        _item: &CompletionItem,
    ) -> makima_commands::CompletionItemNavigation {
        if self.directory_navigation {
            makima_commands::CompletionItemNavigation::Directory
        } else {
            makima_commands::CompletionItemNavigation::Terminal
        }
    }

    fn lifecycle(
        &self,
        context: &CompletionContext,
        event: &CompletionLifecycleEvent,
        _cancellation: &makima_commands::CancellationToken,
    ) -> Result<(), CompletionError> {
        let (trigger, cancel) = CancelToken::new();
        let terminal = matches!(
            event,
            CompletionLifecycleEvent::Accept(_) | CompletionLifecycleEvent::Cancel
        );
        let (context, trigger) = self.context(context, trigger, terminal);
        let (event, item) = match event {
            CompletionLifecycleEvent::Highlight(item) => (
                CommandArgumentLifecycle::Highlight,
                Some(command_argument_item(item)),
            ),
            CompletionLifecycleEvent::Accept(item) => (
                CommandArgumentLifecycle::Accept,
                Some(command_argument_item(item)),
            ),
            CompletionLifecycleEvent::Cancel => (CommandArgumentLifecycle::Cancel, None),
        };
        self.command_argument_lifecycle
            .submit(CommandArgumentLifecycleRequest {
                context,
                callbacks: self.callbacks.clone(),
                event,
                item,
                cancel,
                _lifecycle_owner: trigger.map(|trigger| LifecycleOwner { _trigger: trigger }),
            });
        Ok(())
    }
}

pub(crate) fn publish_registered_commands(lua: &Lua, plugin: &Arc<str>) -> mlua::Result<()> {
    if lua
        .app_data_ref::<LoadingPlugin>()
        .is_some_and(|loading| loading.0 == *plugin)
    {
        return Ok(());
    }
    let publisher = lua
        .app_data_ref::<CommandPublisher>()
        .ok_or_else(|| mlua::Error::runtime("register_command: not initialized"))?;
    let commands = lua
        .app_data_ref::<CommandHandlerMap>()
        .ok_or_else(|| mlua::Error::runtime("register_command: not initialized"))?;
    let registrations = command_registrations(
        lua,
        commands.get(plugin),
        plugin,
        &publisher.tx,
        &publisher.command_arguments,
        &publisher.command_argument_lifecycle,
    )?;
    replace_command_producer(
        &publisher.registry,
        &publisher.producers,
        plugin,
        registrations,
    )
    .map_err(|error| mlua::Error::runtime(format!("invalid command registration: {error}")))?;
    if let Some(plugin_commands) = commands.get(plugin) {
        let mut generations = publisher.command_generations.lock_unpoisoned();
        generations.retain(|(owner, _), _| owner != plugin);
        generations.extend(
            plugin_commands
                .iter()
                .map(|(name, entry)| ((Arc::clone(plugin), Arc::clone(name)), entry.generation)),
        );
    }
    Ok(())
}

pub(super) fn resolve_command_handler(
    lua: &Lua,
    plugin: &Arc<str>,
    command: &Arc<str>,
    generation: u64,
) -> Option<Function> {
    lua.app_data_ref::<CommandHandlerMap>().and_then(|map| {
        let entry = map.get(plugin)?.get(command)?;
        (entry.generation == generation)
            .then(|| lua.registry_value::<Function>(&entry.handler).ok())
            .flatten()
    })
}

pub(super) fn clone_registry_key(lua: &Lua, key: &RegistryKey) -> mlua::Result<RegistryKey> {
    lua.create_registry_value(lua.registry_value::<LuaValue>(key)?)
}

pub(super) fn completion_callbacks(
    lua: &Lua,
    completion: &ArgumentCompletion,
    argument_schema: Option<Arc<[makima_commands::PositionalArgument]>>,
) -> mlua::Result<Arc<CommandCompletionCallbacks>> {
    Ok(Arc::new(CommandCompletionCallbacks {
        completion: clone_registry_key(lua, &completion.completion)?,
        argument_schema,
        on_highlight: completion
            .on_highlight
            .as_ref()
            .map(|key| clone_registry_key(lua, key))
            .transpose()?,
        on_accept: completion
            .on_accept
            .as_ref()
            .map(|key| clone_registry_key(lua, key))
            .transpose()?,
        on_cancel: completion
            .on_cancel
            .as_ref()
            .map(|key| clone_registry_key(lua, key))
            .transpose()?,
    }))
}

pub(super) fn command_registrations(
    lua: &Lua,
    commands: Option<&HashMap<Arc<str>, crate::api::util::command::CommandEntry>>,
    plugin: &Arc<str>,
    tx: &flume::Sender<Request>,
    command_arguments: &CoalescedLatest<CommandArgumentRequest>,
    command_argument_lifecycle: &CoalescedLatest<CommandArgumentLifecycleRequest>,
) -> mlua::Result<Vec<Registration>> {
    commands
        .into_iter()
        .flatten()
        .map(|(name, entry)| {
            let schema: Option<Arc<[_]>> = entry.arguments.positional().map(Arc::from);
            let argument_completions = entry
                .argument_completions
                .iter()
                .enumerate()
                .map(|(index, completion)| {
                    let Some(completion) = completion else {
                        return Ok(None);
                    };
                    let callbacks = completion_callbacks(lua, completion, schema.clone())?;
                    let directory_navigation = matches!(
                        completion.navigation,
                        Some(crate::api::util::command::ArgumentCompletionNavigation::Directory)
                    );
                    Ok(Some(Arc::new(LuaCommandCompletion {
                        plugin: Arc::clone(plugin),
                        command: Arc::clone(name),
                        argument_index: schema.is_some().then_some(index),
                        directory_navigation,
                        callbacks: Some(callbacks),
                        command_generation: entry.generation,
                        command_arguments: command_arguments.clone(),
                        command_argument_lifecycle: command_argument_lifecycle.clone(),
                        sessions: Mutex::new(HashMap::new()),
                        next_session_id: AtomicU64::new(1),
                    }) as Arc<dyn CommandCompletion>))
                })
                .collect::<mlua::Result<Vec<_>>>()?;
            Ok(Registration {
                spec: CommandSpec {
                    name: Arc::clone(name),
                    aliases: Arc::from([]),
                    arguments: entry.arguments.clone(),
                    docs: CommandDocs {
                        summary: Arc::clone(&entry.description),
                        argument_hint: None,
                    },
                    required_capabilities: if entry.tui_only {
                        TargetCapabilities::from_capability(TargetCapability::InteractiveUi)
                    } else {
                        TargetCapabilities::NONE
                    },
                },
                behavior: Arc::new(LuaCommandBehavior {
                    plugin: Arc::clone(plugin),
                    command: Arc::clone(name),
                    generation: entry.generation,
                    images: entry.images,
                    background: entry.background,
                    wakes_agent: entry.wakes_agent,
                    tx: tx.clone(),
                }),
                argument_completions,
            })
        })
        .collect()
}

pub(super) fn replace_command_producer(
    registry: &CommandRegistry,
    producers: &Mutex<HashMap<Arc<str>, Producer>>,
    plugin: &Arc<str>,
    registrations: Vec<Registration>,
) -> Result<(), RegistrationError> {
    let mut producers = producers.lock_unpoisoned();
    producers
        .entry(Arc::clone(plugin))
        .or_insert_with(|| registry.create_producer(ProducerPrecedence::Plugin))
        .replace(registrations)
}

pub(super) fn command_argument_item(item: &CompletionItem) -> crate::CommandArgumentItem {
    crate::CommandArgumentItem {
        label: item.label.to_string(),
        insertion: item.insertion.to_string(),
        description: item.description.as_ref().map(ToString::to_string),
    }
}

pub(super) struct CommandPublisher {
    pub(super) registry: CommandRegistry,
    pub(super) producers: Arc<Mutex<HashMap<Arc<str>, Producer>>>,
    pub(super) command_generations: Arc<Mutex<CommandGenerationMap>>,
    pub(super) tx: flume::Sender<Request>,
    pub(super) command_arguments: CoalescedLatest<CommandArgumentRequest>,
    pub(super) command_argument_lifecycle: CoalescedLatest<CommandArgumentLifecycleRequest>,
}
