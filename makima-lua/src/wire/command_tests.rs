//! Commands, their arguments and models over the loopback and the direct link.

use std::fs;
use std::path::Path;
use std::sync::Arc;

use futures_lite::future::or;
use makima_agent::command::StandardCommands;
use makima_agent::session::SessionEventPump;
use makima_agent::test_util::MockBackend;
use makima_agent::tools::cli_tool_ctx;
use makima_agent::{
    ActorBackend, AgentContextSnapshot, AgentId, AgentLimits, AgentManagerHandle, AgentMode,
    AgentRef, EffectiveAgentConfig, Envelope, ModeId, ModeRegistry, RunSettings,
};
use makima_commands::{
    ArgumentKind, CancellationToken, CommandArguments, CommandBehavior, CommandCompletion,
    CommandDocs, CommandError, CommandFuture, CommandInvocation, CommandOutcome, CommandRegistry,
    CommandSpec, CompletionContext, CompletionError, CompletionItem as Candidate,
    CompletionLifecycleEvent, CompletionPolicy, PositionalArgument, Producer, ProducerPrecedence,
    Registration, TargetCapabilities,
};
use makima_domain::{ModelId, ModelPolicy};
use makima_providers::login::AuthState;
use makima_providers::provider::unconfigured;
use makima_providers::test_util::{FakeAuth, unchecked_registry};
use makima_providers::{Model, ModelCapabilities, ModelInfo, ModelTier, ModelTiers};
use tempfile::TempDir;
use test_case::test_case;

use super::input_tests::in_time;
use super::*;
use crate::orchestration::{AgentOrchestration, ModelCatalog, ModelListing, TrustedTarget};
use crate::session_commands::PreparedCommands;
use crate::test_support::{HANG_GUARD, hostless_handle};
use crate::{
    CompleteParams, CompletionEvent, CompletionItem, CompletionUpdate, SessionServices,
    SessionSource,
};

const SESSION: &str = "session";
const PICK: &str = "/pick";
const FIRST: &str = "first";
const SECOND: &str = "second";
const COMPLETION: u64 = 7;
const MODE: &str = "build";
const PROVIDER: &str = "test";

/// Offers two items once it is released, and passes on what it hears.
struct Gated {
    asked: flume::Sender<String>,
    release: flume::Receiver<()>,
    heard: flume::Sender<CompletionLifecycleEvent>,
}

impl CommandCompletion for Gated {
    fn complete(
        &self,
        context: CompletionContext,
        _: CancellationToken,
    ) -> CommandFuture<Result<Vec<Candidate>, CompletionError>> {
        self.asked.send(context.argument.to_string()).unwrap();
        let release = self.release.clone();
        Box::pin(async move {
            let _ = release.recv_async().await;
            Ok([FIRST, SECOND]
                .map(|name| Candidate {
                    label: name.into(),
                    insertion: name.into(),
                    description: None,
                })
                .into())
        })
    }

    fn lifecycle(
        &self,
        _: &CompletionContext,
        event: &CompletionLifecycleEvent,
        _: &CancellationToken,
    ) -> Result<(), CompletionError> {
        self.heard.send(event.clone()).unwrap();
        Ok(())
    }
}

struct Nothing;

impl CommandBehavior for Nothing {
    fn execute(&self, _: CommandInvocation) -> CommandFuture<Result<CommandOutcome, CommandError>> {
        Box::pin(async { Ok(CommandOutcome::Completed) })
    }
}

struct Fixture {
    client: SessionClient,
    root: AgentRef,
    asked: flume::Receiver<String>,
    release: flume::Sender<()>,
    heard: flume::Receiver<CompletionLifecycleEvent>,
    cwd: TempDir,
    models: ModelCatalog,
    auth: FakeAuth,
    orchestration: Arc<AgentOrchestration>,
    pick: Producer,
    _standard: StandardCommands,
    _stream: flume::Sender<Envelope>,
    _loopback: Option<(Loopback, flume::Sender<UiAction>)>,
}

fn root_in(cwd: &Path) -> AgentRef {
    let settings = RunSettings {
        provider: unconfigured(),
        model: Model::from_id(ModelId::new("test", "model")),
        fast: false,
        workflow: false,
        thinking: Default::default(),
    };
    let mut config = EffectiveAgentConfig::new(settings, AgentMode::Build)
        .with_mode_def(ModeRegistry::builtin().get(&ModeId::Build));
    config.context = AgentContextSnapshot::new(cwd.to_path_buf());
    let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
    smol::block_on(
        manager.create_root_with_config(Some(config), Vec::new(), None, |_| {
            Ok::<_, String>(Box::new(MockBackend::STRICT) as Box<dyn ActorBackend>)
        }),
    )
    .unwrap()
}

impl Fixture {
    fn new(wire: bool) -> Self {
        let (tx, _) = flume::unbounded();
        let events = hostless_handle(tx.clone(), tx);
        let (port, loopback) = if wire {
            let (host, actions) = flume::unbounded();
            let end = HostEnd::new(actions, &Surfaces::empty(), events);
            let loopback = Loopback::spawn(end).unwrap();
            (loopback.port(), Some((loopback, host)))
        } else {
            (LuaPort::direct(events), None)
        };
        let registry = CommandRegistry::new();
        let standard = StandardCommands::register(&registry, &[]).unwrap();
        let (asked_tx, asked) = flume::unbounded();
        let (release, released) = flume::unbounded();
        let (heard_tx, heard) = flume::unbounded();
        let argument = PositionalArgument::optional("what", ArgumentKind::String)
            .with_completion(CompletionPolicy::Replace);
        let pick = registry.create_producer(ProducerPrecedence::Plugin);
        pick.replace(vec![Registration {
            spec: CommandSpec {
                name: PICK.into(),
                aliases: Arc::from([]),
                arguments: CommandArguments::Positional([argument].into()),
                docs: CommandDocs {
                    summary: PICK.into(),
                    argument_hint: None,
                },
                required_capabilities: TargetCapabilities::NONE,
            },
            behavior: Arc::new(Nothing),
            argument_completions: vec![Some(Arc::new(Gated {
                asked: asked_tx,
                release: released,
                heard: heard_tx,
            }))],
        }])
        .unwrap();

        let cwd = TempDir::new().unwrap();
        let root = root_in(cwd.path());
        let orchestration = Arc::new(AgentOrchestration::default());
        let target = TrustedTarget {
            target: root.clone(),
            template: cli_tool_ctx(cwd.path().to_path_buf()),
        };
        orchestration.register_root(target, None);
        let commands = PreparedCommands::new(registry).activate(
            root.clone(),
            Arc::clone(&orchestration),
            None,
        );
        let auth = FakeAuth::new(AuthState::Missing);
        let offered = [FIRST, SECOND].map(|name| ModelInfo::id_only(name.into()));
        let providers = Arc::new(unchecked_registry(
            vec![(PROVIDER, auth.clone(), offered.to_vec())],
            ModelTiers::default(),
        ));
        let models = ModelCatalog::new(providers, Arc::default());
        let (stream, raw) = flume::unbounded();
        let source = SessionSource::new(root.clone(), &SessionEventPump::new(raw)).with_services(
            SessionServices {
                commands: Some(commands),
                models: Some(models.clone()),
                ..Default::default()
            },
        );
        let client = in_time(port.open_for_test(SESSION.into(), source)).unwrap();
        Self {
            client,
            root,
            asked,
            release,
            heard,
            cwd,
            models,
            auth,
            orchestration,
            pick,
            _standard: standard,
            _stream: stream,
            _loopback: loopback,
        }
    }

    /// Until then the models of the provider are not listed.
    fn log_in(&self) {
        self.auth.set(AuthState::Configured);
        in_time(self.models.check_auth(HANG_GUARD));
    }

    fn ask(&self, name: &str, question: u64, argument: &str) -> flume::Receiver<CompletionUpdate> {
        self.client.complete(CompleteParams {
            session_id: String::new(),
            completion: COMPLETION,
            question,
            agent: Some(self.root.id()),
            name: name.into(),
            arguments: argument.into(),
            argument: argument.into(),
            index: 0,
            range: 0..argument.len(),
            mode: MODE.into(),
        })
    }

    /// The last candidates, or `None` when another question took its place.
    fn answer(&self, updates: &flume::Receiver<CompletionUpdate>) -> Option<Vec<CompletionItem>> {
        in_time(or(
            async {
                while let Ok(update) = updates.recv_async().await {
                    if update.finished {
                        return Some(update.items);
                    }
                }
                None
            },
            async {
                loop {
                    self.client.changed().await;
                }
            },
        ))
    }

    /// The models that the client knows once {done} is true for them.
    fn listing(&self, done: impl Fn(&ModelListing) -> bool) -> Arc<ModelListing> {
        in_time(async {
            loop {
                if let Some(listing) = self.client.models().filter(|listing| done(listing)) {
                    return listing;
                }
                self.client.changed().await;
            }
        })
    }

    fn heard(&self) -> CompletionLifecycleEvent {
        let _ = self.client.sync().recv();
        self.heard.recv_timeout(HANG_GUARD).unwrap()
    }
}

#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn a_path_completes_where_its_agent_works(wire: bool) {
    let fixture = Fixture::new(wire);
    fs::create_dir(fixture.cwd.path().join(FIRST)).unwrap();
    fs::write(fixture.cwd.path().join(SECOND), "").unwrap();
    let items = fixture.answer(&fixture.ask("/cd", 1, "")).unwrap();
    let path = format!("{FIRST}/");
    let expected = CompletionItem {
        label: path.clone(),
        insertion: path,
        description: None,
        descend: true,
    };
    assert_eq!(items, [expected]);
}

#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn only_the_last_question_is_answered(wire: bool) {
    let fixture = Fixture::new(wire);
    let outdated = fixture.ask(PICK, 1, "f");
    assert_eq!(fixture.asked.recv_timeout(HANG_GUARD).unwrap(), "f");
    let latest = fixture.ask(PICK, 2, "fi");
    assert_eq!(fixture.asked.recv_timeout(HANG_GUARD).unwrap(), "fi");
    for _ in 0..2 {
        fixture.release.send(()).unwrap();
    }
    assert_eq!(fixture.answer(&latest).unwrap().len(), 2);
    assert_eq!(fixture.answer(&outdated), None);
}

#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn a_command_hears_what_its_client_does_with_a_candidate(wire: bool) {
    let fixture = Fixture::new(wire);
    let updates = fixture.ask(PICK, 1, "");
    fixture.release.send(()).unwrap();
    let [first, second] = fixture.answer(&updates).unwrap().try_into().unwrap();
    let tell = |event| fixture.client.tell_completion(COMPLETION, event);
    tell(CompletionEvent::Highlight { item: second });
    tell(CompletionEvent::Accept { item: first });
    let name = |event| match event {
        CompletionLifecycleEvent::Highlight(item) => (false, item.label.to_string()),
        CompletionLifecycleEvent::Accept(item) => (true, item.label.to_string()),
        CompletionLifecycleEvent::Cancel => panic!("nobody cancelled"),
    };
    assert_eq!(name(fixture.heard()), (false, SECOND.into()));
    assert_eq!(name(fixture.heard()), (true, FIRST.into()));

    let _ = fixture.ask(PICK, 2, "");
    tell(CompletionEvent::Cancel);
    assert_eq!(fixture.heard(), CompletionLifecycleEvent::Cancel);
}

#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn a_completion_ends_with_its_client_and_with_its_command(wire: bool) {
    let fixture = Fixture::new(wire);
    let updates = fixture.ask(PICK, 1, "");
    fixture.asked.recv_timeout(HANG_GUARD).unwrap();
    fixture.pick.replace(Vec::new()).unwrap();
    assert_eq!(fixture.heard(), CompletionLifecycleEvent::Cancel);
    fixture.release.send(()).unwrap();
    assert_eq!(fixture.answer(&updates), Some(Vec::new()));

    let fixture = Fixture::new(wire);
    let _ = fixture.ask(PICK, 1, "");
    fixture.asked.recv_timeout(HANG_GUARD).unwrap();
    let heard = fixture.heard.clone();
    drop(fixture);
    assert_eq!(
        heard.recv_timeout(HANG_GUARD),
        Ok(CompletionLifecycleEvent::Cancel)
    );
}

#[test_case("/unknown", 0..0; "unknown_command")]
#[test_case(PICK, 1..2; "inside_a_character")]
#[test_case(PICK, 0..9; "past_the_end")]
fn what_cannot_be_completed_has_no_candidates(name: &str, range: std::ops::Range<usize>) {
    let fixture = Fixture::new(true);
    let updates = fixture.client.complete(CompleteParams {
        session_id: String::new(),
        completion: COMPLETION,
        question: 1,
        agent: Some(AgentId::generate()),
        name: name.into(),
        arguments: "é".into(),
        argument: String::new(),
        index: 0,
        range,
        mode: MODE.into(),
    });
    assert_eq!(fixture.answer(&updates), Some(Vec::new()));
}

#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn the_model_list_follows_the_catalog_and_the_tiers(wire: bool) {
    let fixture = Fixture::new(wire);
    fixture.listing(|listing| listing.models.is_empty());
    fixture.log_in();
    let listing = fixture.listing(|listing| !listing.models.is_empty());
    assert_eq!(listing.models[0].id, ModelId::new(PROVIDER, FIRST));
    assert_eq!(&*listing.models[0].provider_name, PROVIDER);

    // A tier can go to a model that nobody lists.
    let unlisted = ModelId::new("other", SECOND);
    let assign = |assigned| {
        fixture
            .client
            .assign_tier(unlisted.clone(), ModelTier::Strong, assigned)
            .unwrap();
    };
    assign(true);
    let listing = fixture.listing(|listing| !listing.assigned.is_empty());
    assert_eq!(listing.assigned, [(ModelTier::Strong, unlisted.clone())]);
    assert!(listing.models.iter().all(|listed| listed.id != unlisted));
    assign(false);
    fixture.listing(|listing| listing.assigned.is_empty());
}

#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn an_agent_that_may_not_use_every_model_is_told_apart(wire: bool) {
    let fixture = Fixture::new(wire);
    let [first, second] = [FIRST, SECOND].map(|name| ModelId::new(PROVIDER, name));
    fixture.log_in();
    let listing = fixture.listing(|listing| listing.models.len() == 2);
    assert!(listing.limits.is_empty());

    let mut template = cli_tool_ctx(fixture.cwd.path().to_path_buf());
    template.model_policy = Arc::new(ModelPolicy::new(&[], &[second.to_string()]).unwrap());
    let target = TrustedTarget {
        target: fixture.root.clone(),
        template,
    };
    fixture.orchestration.register_root(target, None);
    // The worker looks again with whatever happens next.
    fixture.client.set_title(FIRST.into()).unwrap();
    let listing = fixture.listing(|listing| !listing.limits.is_empty());
    assert_eq!(listing.limits, [(fixture.root.id(), vec![first])]);
    assert_eq!(listing.models.len(), 2);
}

/// The client forgets its answers with every list.
#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn a_login_brings_a_new_list(wire: bool) {
    let fixture = Fixture::new(wire);
    let before = fixture.listing(|_| true);
    let answer = fixture
        .client
        .ask_capabilities(ModelId::new("unknown", FIRST));
    let capabilities = in_time(async {
        loop {
            if let Some(capabilities) = fixture.client.poll_capabilities(&answer) {
                return capabilities;
            }
            smol::future::yield_now().await;
        }
    });
    assert_eq!(capabilities, ModelCapabilities::NONE);
    fixture.models.forget_capabilities();
    let after = in_time(async {
        loop {
            let listing = fixture.client.models().unwrap();
            if !Arc::ptr_eq(&listing, &before) {
                return listing;
            }
            fixture.client.changed().await;
        }
    });
    assert_eq!(after, before);
}
