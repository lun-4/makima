use makima_domain::LockExt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::task::{Context, Poll, Wake, Waker};
use std::thread;
use std::time::Duration;

use super::*;
use crate::completion::{CompletionInvalidation, CompletionPublisher, CompletionSource};

mod completion;
mod dispatch;
mod registry;
mod spec;

/// Only guards against hangs; generous so a loaded runner cannot trip it.
const LOCK_RELEASE_TIMEOUT: Duration = Duration::from_secs(30);

struct OutcomeBehavior(CommandOutcome);
struct CountingBehavior(Arc<AtomicU64>);

impl CommandBehavior for OutcomeBehavior {
    fn execute(
        &self,
        _invocation: CommandInvocation,
    ) -> CommandFuture<Result<CommandOutcome, CommandError>> {
        let outcome = self.0.clone();
        Box::pin(async move { Ok(outcome) })
    }
}

impl CommandBehavior for CountingBehavior {
    fn execute(
        &self,
        _invocation: CommandInvocation,
    ) -> CommandFuture<Result<CommandOutcome, CommandError>> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Box::pin(async { Ok(CommandOutcome::Completed) })
    }
}

struct Host;

#[derive(Default)]
struct CompletionProbe {
    completions: AtomicU64,
    events: Mutex<Vec<CompletionLifecycleEvent>>,
    reenter: Option<CommandRegistry>,
}

struct BlockingCompletion {
    entered: mpsc::SyncSender<()>,
    release: Mutex<mpsc::Receiver<()>>,
    events: Mutex<Vec<CompletionLifecycleEvent>>,
}

struct SnapshotProvider {
    started: mpsc::SyncSender<CompletionPublisher>,
    release: Arc<Mutex<mpsc::Receiver<()>>>,
    events: Arc<Mutex<Vec<CompletionLifecycleEvent>>>,
    navigation: Arc<Mutex<CompletionItemNavigation>>,
    preview: Mutex<Option<CompletionItem>>,
}

struct ReleaseSender(Option<mpsc::SyncSender<()>>);

impl ReleaseSender {
    fn send(&mut self) {
        self.0.take().unwrap().send(()).unwrap();
    }
}

struct ContextProbe {
    context: Mutex<Option<CompletionContext>>,
}

struct UnavailableCompletion;

impl CommandCompletion for UnavailableCompletion {
    fn complete(
        &self,
        _context: CompletionContext,
        _cancellation: CancellationToken,
    ) -> CommandFuture<Result<Vec<CompletionItem>, CompletionError>> {
        Box::pin(async { Err(CompletionError::Unavailable) })
    }
}

struct StaticCompletion(&'static str);

impl CommandCompletion for StaticCompletion {
    fn complete(
        &self,
        _context: CompletionContext,
        _cancellation: CancellationToken,
    ) -> CommandFuture<Result<Vec<CompletionItem>, CompletionError>> {
        let item = completion_item(self.0);
        Box::pin(async move { Ok(vec![item]) })
    }
}

type VariadicCompletionCall = (Arc<str>, Arc<[ParsedArgument]>);

struct VariadicCompletionProbe {
    calls: Arc<Mutex<Vec<VariadicCompletionCall>>>,
}

impl CommandCompletion for VariadicCompletionProbe {
    fn complete(
        &self,
        context: CompletionContext,
        _cancellation: CancellationToken,
    ) -> CommandFuture<Result<Vec<CompletionItem>, CompletionError>> {
        self.calls
            .lock_unpoisoned()
            .push((Arc::clone(&context.argument), context.preceding_arguments));
        Box::pin(async { Ok(Vec::new()) })
    }
}

struct FirstRequestBlockingCompletion {
    entered: mpsc::SyncSender<()>,
    release: Mutex<mpsc::Receiver<()>>,
}

struct ReentrantRegistryWaker {
    registry: CommandRegistry,
    woke: mpsc::SyncSender<()>,
}

struct CompletionSessionWaker {
    session: CompletionSession,
    result: mpsc::SyncSender<CompletionResult>,
}

impl Wake for ReentrantRegistryWaker {
    fn wake(self: Arc<Self>) {
        drop(self.registry.subscribe());
        self.woke.send(()).unwrap();
    }
}

impl Wake for CompletionSessionWaker {
    fn wake(self: Arc<Self>) {
        let result = futures_lite::future::block_on(self.session.complete(
            Arc::from(""),
            Arc::from(""),
            0,
            Arc::from("insert"),
        ));
        self.result.send(result).unwrap();
    }
}

impl CommandCompletion for CompletionProbe {
    fn complete(
        &self,
        _context: CompletionContext,
        _cancellation: CancellationToken,
    ) -> CommandFuture<Result<Vec<CompletionItem>, CompletionError>> {
        self.completions.fetch_add(1, Ordering::Relaxed);
        Box::pin(async {
            Ok(vec![CompletionItem {
                label: Arc::from("candidate"),
                insertion: Arc::from("candidate"),
                description: None,
            }])
        })
    }

    fn lifecycle(
        &self,
        _context: &CompletionContext,
        event: &CompletionLifecycleEvent,
        _cancellation: &CancellationToken,
    ) -> Result<(), CompletionError> {
        if let Some(registry) = &self.reenter {
            drop(registry.create_producer(ProducerPrecedence::Plugin));
        }
        self.events.lock_unpoisoned().push(event.clone());
        Ok(())
    }
}

impl CommandCompletion for SnapshotProvider {
    fn complete(
        &self,
        _context: CompletionContext,
        _cancellation: CancellationToken,
    ) -> CommandFuture<Result<Vec<CompletionItem>, CompletionError>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn complete_incremental(
        &self,
        _context: CompletionContext,
        _cancellation: CancellationToken,
        publisher: CompletionPublisher,
    ) -> CommandFuture<Result<(), CompletionError>> {
        let started = self.started.clone();
        let release = Arc::clone(&self.release);
        Box::pin(async move {
            started.send(publisher).unwrap();
            release.lock_unpoisoned().recv().unwrap();
            Ok(())
        })
    }

    fn navigation(
        &self,
        _context: &CompletionContext,
        _item: &CompletionItem,
    ) -> CompletionItemNavigation {
        *self.navigation.lock_unpoisoned()
    }

    fn lifecycle(
        &self,
        _context: &CompletionContext,
        event: &CompletionLifecycleEvent,
        _cancellation: &CancellationToken,
    ) -> Result<(), CompletionError> {
        *self.preview.lock().unwrap() = match event {
            CompletionLifecycleEvent::Highlight(item) => Some(item.clone()),
            _ => None,
        };
        self.events.lock_unpoisoned().push(event.clone());
        Ok(())
    }
}

impl CommandCompletion for ContextProbe {
    fn complete(
        &self,
        context: CompletionContext,
        _cancellation: CancellationToken,
    ) -> CommandFuture<Result<Vec<CompletionItem>, CompletionError>> {
        *self.context.lock().unwrap() = Some(context);
        Box::pin(async { Ok(Vec::new()) })
    }
}

impl CommandCompletion for FirstRequestBlockingCompletion {
    fn complete(
        &self,
        context: CompletionContext,
        _cancellation: CancellationToken,
    ) -> CommandFuture<Result<Vec<CompletionItem>, CompletionError>> {
        if context.generation == 0 {
            self.entered.send(()).unwrap();
            self.release.lock_unpoisoned().recv().unwrap();
        }
        Box::pin(async {
            Ok(vec![CompletionItem {
                label: Arc::from("candidate"),
                insertion: Arc::from("candidate"),
                description: None,
            }])
        })
    }
}

impl CommandCompletion for BlockingCompletion {
    fn complete(
        &self,
        _context: CompletionContext,
        _cancellation: CancellationToken,
    ) -> CommandFuture<Result<Vec<CompletionItem>, CompletionError>> {
        self.entered.send(()).unwrap();
        self.release.lock_unpoisoned().recv().unwrap();
        Box::pin(async {
            Ok(vec![CompletionItem {
                label: Arc::from("candidate"),
                insertion: Arc::from("candidate"),
                description: None,
            }])
        })
    }

    fn lifecycle(
        &self,
        _context: &CompletionContext,
        event: &CompletionLifecycleEvent,
        _cancellation: &CancellationToken,
    ) -> Result<(), CompletionError> {
        self.events.lock_unpoisoned().push(event.clone());
        Ok(())
    }
}

impl CommandHost for Host {
    fn request(&self, _request: HostRequest) -> CommandFuture<Result<HostResponse, CommandError>> {
        Box::pin(async { Ok(HostResponse::Completed) })
    }
}

fn registration(name: &str, capabilities: TargetCapabilities) -> Registration {
    registration_with(
        name,
        &[],
        Arc::new(OutcomeBehavior(CommandOutcome::Completed)),
        capabilities,
    )
}

fn registration_with(
    name: &str,
    aliases: &[&str],
    behavior: Arc<dyn CommandBehavior>,
    capabilities: TargetCapabilities,
) -> Registration {
    Registration {
        spec: CommandSpec {
            name: Arc::from(name),
            aliases: aliases.iter().copied().map(Arc::from).collect(),
            arguments: CommandArguments::Raw { required: false },
            docs: CommandDocs {
                summary: Arc::from("test command"),
                argument_hint: None,
            },
            required_capabilities: capabilities,
        },
        behavior,
        argument_completions: Vec::new(),
    }
}

fn completion_registration(completion: Arc<dyn CommandCompletion>) -> Registration {
    positional_registration_with_completion(
        "/complete",
        Arc::from([PositionalArgument::required("value", ArgumentKind::String)
            .with_completion(CompletionPolicy::Replace)]),
        Arc::new(OutcomeBehavior(CommandOutcome::Completed)),
        Some(completion),
    )
}

fn positional_registration(
    name: &str,
    arguments: Arc<[PositionalArgument]>,
    behavior: Arc<dyn CommandBehavior>,
) -> Registration {
    positional_registration_with_completion(name, arguments, behavior, None)
}

fn positional_registration_with_completion(
    name: &str,
    arguments: Arc<[PositionalArgument]>,
    behavior: Arc<dyn CommandBehavior>,
    completion: Option<Arc<dyn CommandCompletion>>,
) -> Registration {
    Registration {
        spec: CommandSpec {
            name: Arc::from(name),
            aliases: Arc::from([]),
            arguments: CommandArguments::Positional(Arc::clone(&arguments)),
            docs: CommandDocs {
                summary: Arc::from("test command"),
                argument_hint: None,
            },
            required_capabilities: TargetCapabilities::NONE,
        },
        behavior,
        argument_completions: vec![completion; arguments.len()],
    }
}

fn completion_session(
    registry: &CommandRegistry,
    producer: &Producer,
    completion: Arc<dyn CommandCompletion>,
) -> CompletionSession {
    producer
        .replace(vec![completion_registration(completion)])
        .unwrap();
    let target = registry.bind_target(TargetCapabilities::NONE, Arc::new(Host));
    let command = registry.resolve_for(&target, "/complete").unwrap();
    registry.open_completion(command, target.id()).unwrap()
}

fn complete_once(session: &CompletionSession) -> CompletionCandidate {
    let CompletionResult::Items(mut items) = futures_lite::future::block_on(session.complete(
        Arc::from(""),
        Arc::from(""),
        0,
        Arc::from("insert"),
    )) else {
        panic!("completion did not return items");
    };
    items.pop().unwrap()
}

fn completion_item(value: &str) -> CompletionItem {
    CompletionItem {
        label: Arc::from(value),
        insertion: Arc::from(value),
        description: None,
    }
}

type SnapshotFixture = (
    Arc<SnapshotProvider>,
    mpsc::Receiver<CompletionPublisher>,
    ReleaseSender,
    Arc<Mutex<Vec<CompletionLifecycleEvent>>>,
);

fn gated_snapshot_provider(navigation: CompletionItemNavigation) -> SnapshotFixture {
    let (started_tx, started_rx) = mpsc::sync_channel(1);
    let (release_tx, release_rx) = mpsc::sync_channel(1);
    let events = Arc::new(Mutex::new(Vec::new()));
    let release = Arc::new(Mutex::new(release_rx));
    (
        Arc::new(SnapshotProvider {
            started: started_tx,
            release,
            events: Arc::clone(&events),
            navigation: Arc::new(Mutex::new(navigation)),
            preview: Mutex::new(None),
        }),
        started_rx,
        ReleaseSender(Some(release_tx)),
        events,
    )
}

fn snapshot_session(
    provider: Arc<dyn CommandCompletion>,
    policy: CompletionPolicy,
    defaults: CompletionProviders,
) -> (CommandRegistry, CompletionSession) {
    let registry = CommandRegistry::new();
    let producer = registry.create_producer(ProducerPrecedence::Application);
    let mut argument = PositionalArgument::required("value", ArgumentKind::String);
    argument.completion = policy;
    producer
        .replace(vec![
            positional_registration(
                "/snapshot",
                Arc::from([argument]),
                Arc::new(OutcomeBehavior(CommandOutcome::Completed)),
            )
            .with_argument_completion("value", provider),
        ])
        .unwrap();
    let target = registry.bind_target(TargetCapabilities::NONE, Arc::new(Host));
    let command = registry.resolve_for(&target, "/snapshot").unwrap();
    let session = registry
        .open_completion_with_defaults(command, target.id(), defaults, Arc::from(""))
        .unwrap();
    (registry, session)
}

fn start_snapshot(session: &CompletionSession) -> thread::JoinHandle<CompletionResult> {
    let session = session.clone();
    thread::spawn(move || {
        futures_lite::future::block_on(session.complete_input_with_sink(
            CompletionInput {
                arguments: Arc::from(""),
                argument: Arc::from(""),
                argument_index: 0,
                argument_range: Some(0..0),
                mode: Arc::from("insert"),
            },
            None,
        ))
    })
}
