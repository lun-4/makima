//! Input over the loopback and over the direct link that fixtures use.

use std::borrow::Cow;
use std::collections::VecDeque;
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use futures_lite::future::or;
use makima_agent::actor::{ActorCheckpoint, ActorHistory, ConfigChange, ToolLifecycleTrigger};
use makima_agent::journal::Draft;
use makima_agent::manager::{
    AgentIncarnation, ResidentAgent, SpawnPublication, SpawnRestoration, SubmitOptions,
};
use makima_agent::permissions::PermissionManager;
use makima_agent::plan_state;
use makima_agent::session::{AnswerRouter, SessionEventPump};
use makima_agent::test_util::MockBackend;
use makima_agent::tools::{
    DescriptionContext, ParseError, RegisteredTool, Tool, ToolInvocation, ToolSource,
};
use makima_agent::{
    ActorBackend, ActorWorkIdentity, ActorWorkKind, AgentActorHandle, AgentEvent, AgentId,
    AgentInput, AgentLimits, AgentManagerHandle, AgentMode, AgentRef, BackendResult, CancelToken,
    CompactionOutcome, DoneReason, EffectiveAgentConfig, Envelope, ImageMediaType, ImageSource,
    ModeId, ModeRegistry, RunSettings, SessionMailbox, SubagentInfo, SubmitWhen,
    TurnAdmissionOptions, TurnContext, TurnFailure, TurnFailureKind, TurnOrigin, TurnOutcome,
    TurnProvenance, WorkKind,
};
use makima_config::{PermissionsConfig, ProjectConfig};
use makima_domain::ModelId;
use makima_domain::id::MakimaId;
use makima_protocol::acp::{SESSION_CANCEL, SESSION_PROMPT};
use makima_protocol::input::CompactParams;
use makima_protocol::method::{
    HELLO, METHODS, QUEUE_REMOVE, Route, SESSION_ADMITTED, SESSION_CANCELLED, SESSION_COMPACT,
    SESSION_EVENT, SESSION_INPUT, SUBSCRIBE, TOOL_BUF_RESYNC,
};
use makima_protocol::queue::{QueueEntryId, QueueRemoveParams};
use makima_protocol::rpc::{METHOD_NOT_FOUND, Notification, Outcome, RequestId};
use makima_providers::provider::{BoxFuture, unconfigured};
use makima_providers::{Model, TokenUsage};
use makima_storage::StateDir;
use makima_storage::plugin_session::PluginSession;
use makima_storage::session_lock::{self, ClaimedSessionLock};
use makima_storage::session_state::{StoredAgentSpec, StoredModeCeiling};
use serde_json::{Value, json};
use tempfile::TempDir;
use test_case::test_case;

use super::input::{NOT_CONFIGURABLE, REWIND_OVER, SessionInput, Shared};
use super::session::SessionClient;
use super::socket_tests::Cable;
use super::typed_client::{SessionNews, TypedClient};
use super::*;
#[cfg(unix)]
use crate::ShellNews;
use crate::plan_approval::NOT_SUBMITTED;
use crate::test_support::{HANG_GUARD, hostless_handle};
use crate::{
    Admission, AgentLifecycle, ConfigureChange, GoesIn, InputState, Interrupted, PlanChange,
    PromptWhen, QueueEntryKind, SessionServices, SessionSource, SessionState, TurnStatus,
    Unanswered,
};

const SESSION: &str = "session";
const FIRST: &str = "first";
const SECOND: &str = "second";
const COMPACT: &str = "/compact";
const IMAGE: &str = "aW1hZ2U=";
const PLAN: &str = "/plans/next.md";
const PLAN_FILE: &str = "plan.md";
const TOOL: &str = "controlled";
const NEVER: &str = "the agent never got there";

/// Reports each input, then runs until it is released or cancelled.
#[derive(Clone)]
struct GatedBackend {
    entered: flume::Sender<AgentInput>,
    release: flume::Receiver<()>,
}

impl ActorBackend for GatedBackend {
    fn run_turn<'a>(
        &'a mut self,
        _: ActorHistory<'a>,
        context: TurnContext,
        input: AgentInput,
        _: WorkKind,
    ) -> BoxFuture<'a, BackendResult> {
        Box::pin(async move {
            if let Some(inbox) = &context.inbox {
                inbox.take_initial_submission();
            }
            self.entered.send(input).unwrap();
            let (agent, turn) = (context.agent_id, context.turn_id.unwrap());
            let usage = TokenUsage::default();
            BackendResult::EnteredRun(
                or(
                    async {
                        self.release.recv_async().await.unwrap();
                        TurnOutcome::completed(agent, turn, usage, 1, DoneReason::EndTurn)
                    },
                    async {
                        context.cancel.cancelled().await;
                        let reason = context.cancel_reason.reason().unwrap();
                        TurnOutcome::cancelled(agent, turn, usage, 0, reason)
                    },
                )
                .await,
            )
        })
    }

    fn run_compact<'a>(
        &'a mut self,
        _: ActorHistory<'a>,
        context: TurnContext,
        _: Option<&'a str>,
    ) -> BoxFuture<'a, BackendResult> {
        Box::pin(async move {
            context.cancel.cancelled().await;
            BackendResult::compacted(CompactionOutcome::Cancelled)
        })
    }
}

struct Fixture {
    client: TypedClient,
    root: AgentRef,
    actor: AgentActorHandle,
    stream: flume::Sender<Envelope>,
    entered: flume::Receiver<AgentInput>,
    release: flume::Sender<()>,
    _loopback: Option<(Loopback, flume::Sender<UiAction>)>,
}

impl Fixture {
    fn new(wire: bool) -> Self {
        Self::with_services(wire, SessionServices::default())
    }

    fn with_services(wire: bool, services: SessionServices) -> Self {
        let (tx, _) = flume::unbounded();
        let events = hostless_handle(tx.clone(), tx);
        let (port, loopback) = if wire {
            let (host, actions) = flume::unbounded();
            let loopback = Loopback::spawn(HostEnd {
                events,
                ..HostEnd::from(actions)
            })
            .unwrap();
            (loopback.port(), Some((loopback, host)))
        } else {
            (LuaPort::direct(events), None)
        };
        Self {
            _loopback: loopback,
            ..Self::on(&port, services)
        }
    }

    fn on(port: &LuaPort, services: SessionServices) -> Self {
        let (entered_tx, entered) = flume::unbounded();
        let (release, released) = flume::unbounded();
        let backend = GatedBackend {
            entered: entered_tx,
            release: released,
        };
        let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
        let root = smol::block_on(manager.create_root_with_config(
            Some(config()),
            Vec::new(),
            None,
            |_| Ok::<_, String>(Box::new(backend) as Box<dyn ActorBackend>),
        ))
        .unwrap();
        let (stream, raw) = flume::unbounded();
        let source = source(&root, raw).with_services(services);
        let client: TypedClient = smol::block_on(port.open_for_test(SESSION.into(), source))
            .unwrap()
            .into();
        Self {
            client,
            actor: root.actor().unwrap(),
            root,
            stream,
            entered,
            release,
            _loopback: None,
        }
    }

    /// Typed by a user whose client showed run {shown} last, or shows one now.
    fn prompt(&self, text: &str, shown: Option<u64>) -> Result<Admission, Unanswered<Admission>> {
        self.client.prompt(Prompt {
            shown,
            draws: true,
            ..typed(self.root.id(), text)
        })
    }

    fn queue(&self, text: &str) -> Admission {
        self.client
            .prompt(Prompt {
                when: PromptWhen::Queue,
                ..typed(self.root.id(), text)
            })
            .unwrap()
    }

    fn running(&self, text: &str) -> AgentInput {
        let input = self.entered.recv_timeout(HANG_GUARD).unwrap();
        assert_eq!(input.message, text);
        input
    }

    /// The root once the client has all that happened so far.
    fn input(&self) -> Arc<InputState> {
        let _ = self.client.sync().recv();
        self.client.input(self.root.id()).unwrap()
    }

    fn drive_until(&self, done: impl Fn() -> bool) {
        let deadline = Instant::now() + HANG_GUARD;
        while !done() {
            assert!(Instant::now() < deadline, "{NEVER}");
            self.input();
            thread::yield_now();
        }
    }

    fn queued(&self) -> Vec<String> {
        let state = self.input();
        let text = |kind: &QueueEntryKind| match kind {
            QueueEntryKind::Message { text, .. } => text.clone(),
            QueueEntryKind::Compact { .. } => COMPACT.into(),
        };
        state.queue.iter().map(|entry| text(&entry.kind)).collect()
    }

    fn next(&self) -> Envelope {
        match in_time(self.client.next()).unwrap() {
            SessionNews::Agent(envelope) => *envelope,
            SessionNews::Ask(_) => panic!("nobody asked anything"),
            SessionNews::Command(_) => panic!("nobody ran a command"),
            SessionNews::Root => panic!("no child reported"),
            SessionNews::Resumed(_) => panic!("the connection was never lost"),
        }
    }

    fn child(&self) -> AgentRef {
        let backend = Box::new(MockBackend::STRICT) as Box<dyn ActorBackend>;
        let spec = StoredAgentSpec {
            model: Default::default(),
            system: String::new(),
            replace_system: false,
            tools: Vec::new(),
            audience: String::new(),
            mcp: false,
            output_schema: None,
            name: None,
            silent: false,
            auto_deliver: false,
            inherit_provider: false,
            mode_ceiling: StoredModeCeiling {
                restrict_write_to: None,
                tools: None,
            },
            plugin: None,
            fork: None,
        };
        let restoration = SpawnRestoration {
            spec,
            restorable: Ok(()),
        };
        let manager = self.root.manager();
        smol::block_on(manager.spawn_child_trusted_with_publication(
            &self.root,
            config(),
            Default::default(),
            Vec::new(),
            None,
            SpawnPublication::Durable(Some(Box::new(restoration))),
            |_| Ok::<_, String>(backend),
        ))
        .unwrap()
    }
}

fn source(root: &AgentRef, raw: flume::Receiver<Envelope>) -> SessionSource {
    SessionSource::new(root.clone(), &SessionEventPump::new(raw))
}

pub(super) fn in_time<T>(work: impl Future<Output = T>) -> T {
    smol::block_on(or(work, async {
        smol::Timer::after(HANG_GUARD).await;
        panic!("{NEVER}");
    }))
}

fn until(client: &TypedClient, agent: AgentId, done: impl Fn(&InputState) -> bool) {
    in_time(async {
        while !client.input(agent).is_some_and(|state| done(&state)) {
            client.changed().await;
        }
    });
}

fn config() -> EffectiveAgentConfig {
    let settings = RunSettings {
        provider: unconfigured(),
        model: Model::from_id(ModelId::new("test", "model")),
        fast: false,
        workflow: false,
        thinking: Default::default(),
    };
    EffectiveAgentConfig::new(settings, AgentMode::Build)
        .with_mode_def(ModeRegistry::builtin().get(&ModeId::Build))
}

fn typed(agent: AgentId, text: &str) -> Prompt {
    Prompt {
        agent,
        incarnation: None,
        text: text.into(),
        images: Vec::new(),
        mcp_prompt: None,
        when: PromptWhen::Join,
        shown: None,
        draws: false,
    }
}

fn event(event: AgentEvent) -> Envelope {
    Envelope {
        event,
        subagent: None,
        identity: None,
    }
}

#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn a_prompt_starts_a_run_after_the_one_shown_last(wire: bool) {
    const SHOWN: u64 = 41;
    let fixture = Fixture::new(wire);
    let root = fixture.root.id();
    let admission = fixture
        .client
        .prompt(Prompt {
            images: vec![ImageSource::new(ImageMediaType::Png, IMAGE.into())],
            shown: Some(SHOWN),
            draws: true,
            ..typed(root, FIRST)
        })
        .unwrap();
    assert!(admission.starting);
    assert!(admission.presentation > SHOWN);
    let state = fixture.client.input(root).unwrap();
    assert_eq!(
        state.presentation, admission.presentation,
        "the state goes before the admission"
    );
    let input = fixture.running(FIRST);
    assert_eq!(input.images[0].data.as_ref(), IMAGE);
    until(&fixture.client, root, |state| {
        state.status == TurnStatus::Running && state.queue.is_empty()
    });
    fixture.release.send(()).unwrap();
    until(&fixture.client, root, |state| {
        state.status == TurnStatus::Idle
    });
}

#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn a_prompt_during_a_run_joins_or_queues_without_starting(wire: bool) {
    let fixture = Fixture::new(wire);
    let first = fixture.prompt(FIRST, Some(0)).unwrap();
    fixture.running(FIRST);
    let joined = fixture.prompt(SECOND, None).unwrap();
    assert_eq!(joined.presentation, first.presentation);
    assert!(!joined.starting);
    assert_eq!(fixture.queued(), [SECOND]);

    let queued = fixture.queue(FIRST);
    assert!(!queued.starting);
    assert!(queued.presentation > first.presentation);
    assert_eq!(fixture.queued(), [SECOND, FIRST]);

    let refused = fixture.client.prompt(Prompt {
        when: PromptWhen::Idle,
        ..typed(fixture.root.id(), FIRST)
    });
    assert!(refused.is_err(), "the root is busy");
    assert_eq!(fixture.queued(), [SECOND, FIRST]);
}

/// A client that shows no run takes over the one its prompt joined.
#[test]
fn a_prompt_that_joins_an_unseen_run_starts_it_for_the_client() {
    let fixture = Fixture::new(true);
    let unseen = fixture
        .client
        .prompt(typed(fixture.root.id(), FIRST))
        .unwrap();
    assert!(!unseen.starting);
    fixture.running(FIRST);
    let admission = fixture.prompt(SECOND, Some(0)).unwrap();
    assert!(admission.starting);
    assert_eq!(admission.presentation, unseen.presentation);
}

/// Its prompt is not drawn yet, and this one comes after it.
#[test_case(PromptWhen::Join; "joins_it")]
#[test_case(PromptWhen::Queue; "waits_behind_it")]
fn a_prompt_to_a_turn_that_is_about_to_start_starts_nothing(when: PromptWhen) {
    let fixture = Fixture::new(true);
    let (popped, start) = fixture.actor.checkpoints().pause(ActorCheckpoint::AfterPop);
    let first = typed(fixture.root.id(), FIRST);
    fixture.client.prompt(first).unwrap();
    popped.recv_timeout(HANG_GUARD).unwrap();
    let second = Prompt {
        shown: Some(0),
        draws: true,
        when,
        ..typed(fixture.root.id(), SECOND)
    };
    assert!(!fixture.client.prompt(second).unwrap().starting);
    assert_eq!(fixture.queued(), [FIRST, SECOND]);
    start.send(()).unwrap();
    fixture.running(FIRST);
}

fn compact(fixture: &Fixture, incarnation: AgentIncarnation) -> Result<(), String> {
    let params = CompactParams {
        session_id: fixture.client.session_id().to_owned(),
        agent: incarnation.agent_id,
        incarnation: Some(wire_incarnation(incarnation)),
        instructions: None,
    };
    let compacting = Asking::of::<SESSION_COMPACT>(&params, |()| ());
    fixture.client.ask(compacting)
}

#[test]
fn a_prompt_behind_a_compaction_starts_nothing() {
    let fixture = Fixture::new(true);
    let incarnation = fixture.root.incarnation().unwrap();
    compact(&fixture, incarnation).unwrap();
    assert!(fixture.input().compaction_pending);
    let admission = fixture.prompt(FIRST, Some(0)).unwrap();
    assert!(!admission.starting);
    let state = fixture.input();
    assert!(
        state.queue.iter().any(|entry| matches!(
            &entry.kind,
            QueueEntryKind::Message { text, already_displayed: false, .. } if text == FIRST
        )),
        "no bubble shows it, so the panel has to: {state:?}"
    );
}

#[test]
fn a_prompt_behind_held_input_starts_nothing_and_releases_it() {
    let (fail, failing) = flume::unbounded::<()>();
    let backend = MockBackend::STRICT
        .with_input_hold()
        .with_turn(move |_, context, _, _| {
            let failing = failing.clone();
            Box::pin(async move {
                failing.recv_async().await.unwrap();
                let failure = TurnFailure {
                    kind: TurnFailureKind::Provider,
                    diagnostic: FIRST.into(),
                    user_message: FIRST.into(),
                    retryable: false,
                };
                BackendResult::EnteredRun(TurnOutcome::failed(
                    context.agent_id,
                    context.turn_id.unwrap(),
                    TokenUsage::default(),
                    0,
                    failure,
                ))
            })
        });
    let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
    let root = smol::block_on(manager.create_root(Vec::new(), None, Box::new(backend))).unwrap();
    let (_stream, raw) = flume::unbounded();
    let source = SessionSource::new(root.clone(), &SessionEventPump::new(raw));
    let client =
        TypedClient::from(smol::block_on(SessionClient::direct(SESSION.into(), source)).unwrap());
    client.prompt(typed(root.id(), FIRST)).unwrap();
    client
        .prompt(Prompt {
            when: PromptWhen::Queue,
            ..typed(root.id(), SECOND)
        })
        .unwrap();
    fail.send(()).unwrap();
    until(&client, root.id(), |state| state.held);
    let admission = client
        .prompt(Prompt {
            shown: Some(0),
            draws: true,
            ..typed(root.id(), FIRST)
        })
        .unwrap();
    assert!(!admission.starting, "the held input goes first");
    assert!(!client.input(root.id()).unwrap().held);
}

#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn a_refused_prompt_says_why(wire: bool) {
    let fixture = Fixture::new(wire);
    let stranger = AgentId::generate();
    let refused = fixture.client.prompt(typed(stranger, FIRST));
    let Err(Unanswered::Refused(error)) = refused else {
        panic!("nobody has this agent: {refused:?}");
    };
    assert!(error.contains(&stranger.to_string()), "{error}");
    let mut stale = fixture.root.incarnation().unwrap();
    stale.reservation += 1;
    let refused = fixture.client.prompt(Prompt {
        incarnation: Some(stale.clone()),
        ..typed(fixture.root.id(), FIRST)
    });
    assert!(refused.is_err(), "another activation took over");
    assert!(compact(&fixture, stale).is_err());
    assert!(fixture.actor.latest_ticket().is_none());
}

#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn a_cancel_fences_queued_events_and_the_next_prompt_goes_past_it(wire: bool) {
    let fixture = Fixture::new(wire);
    let root = fixture.root.id();
    let first = fixture.prompt(FIRST, Some(0)).unwrap();
    fixture.running(FIRST);
    let work = ActorWorkKind::Control { operation_id: 0 };
    for id in [FIRST, SECOND] {
        fixture
            .stream
            .send(Envelope {
                identity: Some(ActorWorkIdentity::new(root, work, first.presentation)),
                ..event(AgentEvent::ToolExecutionStart { call: id.into() })
            })
            .unwrap();
    }
    let fence = fixture.client.cancel(root, first.presentation).unwrap();
    assert!(fence > first.presentation);
    let next = fixture.prompt(SECOND, Some(fence)).unwrap();
    assert!(next.starting);
    assert!(next.presentation > fence);
    for _ in 0..2 {
        assert!(fixture.next().presentation().unwrap() <= fence);
    }
    fixture.running(SECOND);
}

#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn cancelling_a_stranger_is_refused(wire: bool) {
    let fixture = Fixture::new(wire);
    assert!(fixture.client.cancel(AgentId::generate(), 0).is_err());
}

#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn a_removed_entry_is_gone_with_the_answer(wire: bool) {
    let fixture = Fixture::new(wire);
    let root = fixture.root.id();
    fixture.prompt(FIRST, Some(0)).unwrap();
    fixture.running(FIRST);
    fixture.prompt(SECOND, None).unwrap();
    let entry = fixture.input().queue[0].clone();
    assert_eq!(entry.goes_in, Some(GoesIn::NextStep));
    let removed = fixture.client.remove_queued(root, entry.id).unwrap();
    assert_eq!(removed.unwrap().text, SECOND);
    assert!(fixture.client.input(root).unwrap().queue.is_empty());
    let again = fixture.client.remove_queued(root, entry.id).unwrap();
    assert_eq!(again, None);
}

#[test]
fn a_removed_message_comes_with_its_images() {
    let fixture = Fixture::new(true);
    let root = fixture.root.id();
    fixture.prompt(FIRST, Some(0)).unwrap();
    fixture.running(FIRST);
    let image = ImageSource::new(ImageMediaType::Png, "aW1n".into());
    fixture
        .client
        .prompt(Prompt {
            images: vec![image.clone()],
            ..typed(root, SECOND)
        })
        .unwrap();
    let entry = fixture.input().queue[0].clone();
    assert!(matches!(
        entry.kind,
        QueueEntryKind::Message { images: 1, .. }
    ));
    let removed = fixture.client.remove_queued(root, entry.id).unwrap();
    assert_eq!(removed.unwrap().images, [image]);
}

#[test]
fn an_entry_consumed_before_its_removal_stays_consumed() {
    let fixture = Fixture::new(true);
    fixture.prompt(FIRST, Some(0)).unwrap();
    fixture.running(FIRST);
    fixture.queue(SECOND);
    let entry = fixture.input().queue[0].clone();
    assert_eq!(entry.goes_in, Some(GoesIn::AfterTurn));
    let entry = entry.id;
    fixture.release.send(()).unwrap();
    fixture.running(SECOND);
    let removed = fixture.client.remove_queued(fixture.root.id(), entry);
    let removed = removed.unwrap();
    assert_eq!(removed, None);
    assert!(fixture.input().queue.is_empty());
}

#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn a_state_arrives_before_a_later_event(wire: bool) {
    let fixture = Fixture::new(wire);
    for _ in 0..3 {
        let presentation = fixture.actor.reserve_presentation(0);
        fixture.stream.send(event(AgentEvent::Nudge)).unwrap();
        fixture.next();
        let state = fixture.client.input(fixture.root.id()).unwrap();
        assert_eq!(state.presentation, presentation);
    }
}

#[test]
fn a_dormant_child_takes_input_once_it_woke() {
    let fixture = Fixture::new(true);
    let manager = fixture.root.manager();
    let child = fixture.child();
    let id = child.id();
    until(&fixture.client, id, |state| {
        state.lifecycle == AgentLifecycle::Live
    });
    manager
        .detach_incarnation(&child.incarnation().unwrap())
        .unwrap();
    until(&fixture.client, id, |state| {
        state.lifecycle == AgentLifecycle::Dormant
    });
    assert!(fixture.client.prompt(typed(id, FIRST)).is_err());

    let (entered, inputs) = flume::unbounded();
    let (_release, release) = flume::unbounded();
    let backend = GatedBackend { entered, release };
    let reactivate = move |manager: AgentManagerHandle, agent: AgentId| {
        let backend = Box::new(backend.clone());
        let woken: BoxFuture<'static, _> = Box::pin(async move {
            let resident = ResidentAgent {
                backend,
                config: config(),
                shared_messages: None,
                start: None,
                initialize: None,
            };
            manager
                .ensure_resident_with(agent, |_| async move { Ok(resident) })
                .await?;
            Ok(())
        });
        woken
    };
    manager.set_reactivator(Some(Arc::new(reactivate)));
    in_time(fixture.client.carry(fixture.client.calls().wake(id))).unwrap();
    let state = fixture.client.input(id).unwrap();
    assert_eq!(state.lifecycle, AgentLifecycle::Live);
    fixture.client.prompt(typed(id, FIRST)).unwrap();
    assert_eq!(inputs.recv_timeout(HANG_GUARD).unwrap().message, FIRST);
}

#[test]
fn a_closed_child_takes_no_input() {
    let fixture = Fixture::new(false);
    let child = fixture.child();
    assert!(fixture.client.input(child.id()).is_some());
    child.close_subtree().unwrap();
    let state = fixture.client.input(child.id());
    assert!(state.is_none_or(|state| state.lifecycle.is_over()));
    assert!(fixture.client.prompt(typed(child.id(), FIRST)).is_err());
}

#[cfg(unix)]
#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn a_shell_command_reports_until_it_ends_and_the_agent_reads_it(wire: bool) {
    let fixture = Fixture::new(wire);
    let (client, root) = (&fixture.client, fixture.root.id());
    let ended = |id: &str| {
        in_time(async {
            loop {
                let news = client.next_shell().await.unwrap();
                assert_eq!(news.id, id);
                if let ShellNews::Done { output, is_error } = news.news {
                    return (output, is_error);
                }
            }
        })
    };
    client.run_shell(root, FIRST.into(), format!("echo {FIRST}"), true);
    let (output, is_error) = ended(FIRST);
    assert_eq!(output.trim(), FIRST);
    assert!(!is_error);
    client.run_shell(root, SECOND.into(), "sleep 1000".into(), false);
    client.cancel_shell(SECOND.into());
    assert!(ended(SECOND).1);

    fixture.prompt(SECOND, Some(0)).unwrap();
    let input = fixture.running(SECOND);
    let told = input.preamble[0].user_text().unwrap();
    assert!(told.contains(FIRST), "{told}");
}

#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn a_config_follows_every_commit_until_its_agent_closes(wire: bool) {
    let fixture = Fixture::new(wire);
    let (client, root) = (&fixture.client, fixture.root.id());
    let before = client.config(root).unwrap();
    assert!(!before.workflow);
    assert!(Arc::ptr_eq(&before, &client.config(root).unwrap()));
    let change = fixture.actor.reserve_prepared_operation(None).unwrap();
    in_time(change.commit_when_ready(Some(ConfigChange::ToggleWorkflow))).unwrap();
    let _ = client.sync().recv();
    let after = client.config(root).unwrap();
    assert!(after.workflow);
    assert!(after.generation > before.generation);

    let child = fixture.child();
    let _ = client.sync().recv();
    assert!(client.config(child.id()).is_some());
    child.close_subtree().unwrap();
    until(client, child.id(), |state| state.lifecycle.is_over());
    assert!(client.config(child.id()).is_none());
}

#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn a_session_without_control_refuses_a_change(wire: bool) {
    let fixture = Fixture::new(wire);
    let changing = fixture.client.carry(fixture.client.calls().configure(
        fixture.root.id(),
        None,
        ConfigureChange::ToggleWorkflow,
    ));
    assert_eq!(in_time(changing).unwrap_err(), NOT_CONFIGURABLE);
}

#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn an_open_rewind_keeps_its_agent_idle_until_it_is_cancelled(wire: bool) {
    let fixture = Fixture::new(wire);
    let (client, root) = (&fixture.client, fixture.root.id());
    let held = || {
        let _ = client.sync().recv();
        fixture.actor.prepare_idle().is_err()
    };
    let first = client.ask(client.calls().begin_rewind(root)).unwrap();
    assert_eq!(first.agent, root);
    assert!(held());
    let second = client.ask(client.calls().begin_rewind(root)).unwrap();
    client.tell(client.calls().cancel_rewind(&first));
    assert!(held(), "a replaced offer does not end the one after it");
    client.tell(client.calls().cancel_rewind(&second));
    assert!(!held());
}

#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn a_replaced_rewind_cannot_be_committed(wire: bool) {
    let fixture = Fixture::new(wire);
    let (client, root) = (&fixture.client, fixture.root.id());
    let replaced = client.ask(client.calls().begin_rewind(root)).unwrap();
    let _open = client.ask(client.calls().begin_rewind(root)).unwrap();
    let refused = client
        .ask(client.calls().commit_rewind(&replaced, 0))
        .unwrap_err();
    assert_eq!(refused, REWIND_OVER);
}

#[test]
fn a_client_that_leaves_lets_go_of_its_rewind() {
    let mut fixture = Fixture::new(true);
    let _open = fixture
        .client
        .ask(fixture.client.calls().begin_rewind(fixture.root.id()))
        .unwrap();
    assert!(fixture.actor.prepare_idle().is_err());
    drop(fixture._loopback.take());
    assert!(fixture.actor.prepare_idle().is_ok());
}

#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn drafts_and_titles_reach_the_journal(wire: bool) {
    let Fixture { client, .. } = &Fixture::new(wire);
    client.tell(
        client
            .calls()
            .set_draft(MakimaId::generate(), None, Some(FIRST.into()), None),
    );
    client
        .told(client.calls().set_title(SECOND.into()))
        .unwrap();
    let projection = client.projection().unwrap();
    assert_eq!(projection.draft(None).map(Draft::text), Some(FIRST));
    assert_eq!(projection.title(), SECOND);
    client.tell(
        client
            .calls()
            .set_draft(MakimaId::generate(), None, None, None),
    );
    let _ = client.sync().recv();
    assert_eq!(client.projection().unwrap().draft(None), None);
}

/// A session that this process has the lease of.
struct Leased {
    id: MakimaId,
    lease: ClaimedSessionLock,
    _dir: TempDir,
}

impl Leased {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let id = MakimaId::generate();
        let lease = session_lock::claim(&StateDir::from_path(dir.path().into()), &id)
            .unwrap()
            .unwrap();
        Self {
            id,
            lease,
            _dir: dir,
        }
    }

    fn bind(&self, fixture: &Fixture) {
        let binding = PluginSession::new(self.id, self.lease.publication_guard()).unwrap();
        fixture.root.manager().bind_plugin_session(binding);
    }
}

/// Nobody typed what a plugin tells the agent, so it must not read as a prompt.
#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn a_mailbox_run_reads_its_messages_as_observations(wire: bool) {
    let leased = Leased::new();
    let mailbox = SessionMailbox::new(leased.id);
    let fixture = Fixture::with_services(
        wire,
        SessionServices {
            mailbox: Some(mailbox.clone()),
            ..Default::default()
        },
    );
    leased.bind(&fixture);
    mailbox.push(FIRST.into(), true);
    fixture.input();
    let input = fixture.running("");
    let [told] = input.preamble.as_slice() else {
        panic!("expected one message, got {}", input.preamble.len());
    };
    assert!(told.is_observation());
    assert_eq!(told.user_text(), Some(FIRST));
}

#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn the_queue_settles_after_the_run_that_the_worker_starts(wire: bool) {
    let leased = Leased::new();
    let mailbox = SessionMailbox::new(leased.id);
    let fixture = Fixture::with_services(
        wire,
        SessionServices {
            mailbox: Some(mailbox.clone()),
            ..Default::default()
        },
    );
    leased.bind(&fixture);
    fixture.prompt(FIRST, Some(0)).unwrap();
    fixture.running(FIRST);
    mailbox.push(SECOND.into(), true);
    fixture.release.send(()).unwrap();
    fixture.drive_until(|| !fixture.entered.is_empty());
    fixture.running("");
    fixture.input();
    assert!(fixture.client.is_empty(), "the second run goes on");
    fixture.stream.send(event(AgentEvent::Nudge)).unwrap();
    fixture.release.send(()).unwrap();
    assert!(matches!(fixture.next().event, AgentEvent::Nudge));
    let settled = fixture.next();
    assert!(matches!(settled.event, AgentEvent::QueueSettled));
    assert_eq!(settled.identity.unwrap().agent_id, fixture.root.id());
}

#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn the_session_state_follows_yolo_and_save_errors(wire: bool) {
    let folder = Path::new("/");
    let permissions = Arc::new(PermissionManager::new(
        PermissionsConfig::default(),
        folder.into(),
        ProjectConfig::for_project(folder),
        Arc::default(),
    ));
    permissions.set_yolo(true);
    let fixture = Fixture::with_services(
        wire,
        SessionServices {
            permissions: Some(Arc::clone(&permissions)),
            ..Default::default()
        },
    );
    let client = &fixture.client;
    let journal = fixture.root.manager().journal();
    let until = |done: &dyn Fn(&SessionState) -> bool| {
        in_time(async {
            while !done(&client.state()) {
                client.changed().await;
            }
        });
    };
    assert!(client.state().yolo, "a subscription starts with the state");
    permissions.set_yolo(false);
    until(&|state| !state.yolo);
    assert_eq!(client.state().save_error, None);
    journal.set_checkpoint_error(Some(FIRST.into()));
    until(&|state| state.save_error.as_deref() == Some(FIRST));
    journal.set_checkpoint_error(None);
    until(&|state| state.save_error.is_none());
}

#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn a_plan_change_is_in_the_projection_with_its_answer(wire: bool) {
    let fixture = Fixture::new(wire);
    let (client, root) = (&fixture.client, fixture.root.id());
    let plan = Path::new(PLAN);
    let saved = || plan_state::saved_plan(&client.projection().unwrap(), root, plan).unwrap();
    plan_state::set_written(&fixture.root, plan, true).unwrap();
    let staged = PlanChange::Staged {
        selection: ModelId::new("test", "other").into(),
        model_picked: true,
    };
    client
        .ask(client.calls().change_plan(root, plan, staged.clone()))
        .unwrap();
    assert!(saved().written);
    assert!(saved().model_picked);
    assert_eq!(
        saved().staged_model.unwrap().model_id(),
        Some(ModelId::new("test", "other"))
    );
    client
        .ask(client.calls().change_plan(root, plan, PlanChange::Reopened))
        .unwrap();
    assert!(!saved().written);
    assert!(saved().staged_model.is_some());

    let elsewhere = Path::new("/plans/other.md");
    assert!(
        client
            .ask(client.calls().change_plan(root, elsewhere, staged.clone()))
            .is_err()
    );
    assert!(
        client
            .ask(
                client
                    .calls()
                    .change_plan(AgentId::generate(), plan, staged)
            )
            .is_err()
    );
}

#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn a_plan_is_read_from_where_its_agent_works(wire: bool) {
    let fixture = Fixture::new(wire);
    let (client, root) = (&fixture.client, fixture.root.id());
    assert!(in_time(client.carry(client.calls().read_plan(root, false))).is_err());

    let dir = TempDir::new().unwrap();
    let plan = dir.path().join(PLAN_FILE);
    plan_in(&fixture, &plan);
    assert!(
        in_time(client.carry(client.calls().read_plan(root, false))).is_err(),
        "no such file yet"
    );
    fs::write(&plan, FIRST).unwrap();
    let read = in_time(client.carry(client.calls().read_plan(root, false))).unwrap();
    assert_eq!(read.content, FIRST);
    assert_eq!(Path::new(&read.path), plan);
    assert!(in_time(client.carry(client.calls().read_plan(AgentId::generate(), false))).is_err());
}

/// No file tool wrote it, so nothing else says that it is ready.
#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn a_plan_that_the_user_submits_is_ready_with_the_answer(wire: bool) {
    let fixture = Fixture::new(wire);
    let (client, root) = (&fixture.client, fixture.root.id());
    let dir = TempDir::new().unwrap();
    let plan = dir.path().join(PLAN_FILE);
    let is_ready = || {
        let projection = client.projection().unwrap();
        plan_state::saved_plan(&projection, root, &plan).is_some_and(|saved| saved.written)
    };
    plan_in(&fixture, &plan);
    for (content, submits, ready) in [
        ("", true, false),
        (FIRST, false, false),
        (FIRST, true, true),
    ] {
        fs::write(&plan, content).unwrap();
        let read = in_time(client.carry(client.calls().read_plan(root, submits))).unwrap();
        assert_eq!((read.content.as_str(), is_ready()), (content, ready));
    }

    let elsewhere = dir.path().join("other.md");
    fs::write(&elsewhere, FIRST).unwrap();
    plan_in(&fixture, &elsewhere);
    let refused = in_time(client.carry(client.calls().read_plan(root, true))).unwrap_err();
    assert!(refused.starts_with(NOT_SUBMITTED), "{refused}");
}

/// Has the root plan in {plan}.
fn plan_in(fixture: &Fixture, plan: &Path) {
    let mode = AgentMode::Plan(plan.to_owned());
    let change = fixture.actor.reserve_prepared_operation(None).unwrap();
    in_time(change.commit_when_ready(Some(ConfigChange::Mode {
        mode_def: Some(ModeRegistry::builtin().current(&mode)),
        mode,
    })))
    .unwrap();
}

#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn a_refused_approval_is_told_after_what_came_before_it(wire: bool) {
    let fixture = Fixture::new(wire);
    let client = &fixture.client;
    fixture
        .stream
        .send(event(AgentEvent::TextDelta { text: FIRST.into() }))
        .unwrap();
    let root = fixture.root.id();
    let (approval, approving) =
        client
            .calls()
            .approve_plan(root, false, Default::default(), false, false);
    let approved = client.carry(approving);
    client.tell(client.calls().cancel_approval(approval));
    assert_eq!(in_time(approved).unwrap_err(), NOT_CONFIGURABLE);
    assert!(matches!(client.try_next(), Some(SessionNews::Agent(_))));
}

#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn unfinished_turns_are_counted(wire: bool) {
    let fixture = Fixture::new(wire);
    assert_eq!(
        fixture.client.ask(fixture.client.calls().interrupted()),
        Ok(Interrupted::default())
    );
    fixture.prompt(FIRST, Some(0)).unwrap();
    fixture.running(FIRST);
    let counted = fixture
        .client
        .ask(fixture.client.calls().interrupted())
        .unwrap();
    assert_eq!(counted, Interrupted { turns: 1, calls: 0 });
}

/// An opt-in tool that reports what its controller hears.
struct Controlled(flume::Sender<&'static str>);

impl Tool for Controlled {
    fn name(&self) -> &str {
        TOOL
    }

    fn description(&self, _: &DescriptionContext) -> Cow<'_, str> {
        TOOL.into()
    }

    fn schema(&self) -> Value {
        json!({ "type": "object", "properties": {} })
    }

    fn enabled_by_default(&self) -> bool {
        false
    }

    fn has_lifecycle_controller(&self) -> bool {
        true
    }

    fn reconcile<'a>(
        &'a self,
        _: AgentRef,
        trigger: ToolLifecycleTrigger,
    ) -> BoxFuture<'a, Result<(), String>> {
        let _ = self.0.send(trigger.as_str());
        Box::pin(async { Ok(()) })
    }

    fn parse(&self, _: &Value) -> Result<Box<dyn ToolInvocation>, ParseError> {
        unreachable!("nobody calls it")
    }
}

/// A tool of {root}, with what it hears and what makes it hear of facts.
fn controlled_tool(root: &AgentRef) -> (flume::Receiver<&'static str>, impl Fn() + use<>) {
    let (manager, root) = (root.manager(), root.id());
    manager.enable_tool_attachments();
    let (tell, heard) = flume::unbounded();
    let tool = RegisteredTool {
        tool: Arc::new(Controlled(tell)),
        source: ToolSource::Lua {
            plugin: Arc::from(TOOL),
        },
    };
    let revision = MakimaId::generate();
    let read_facts = move || {
        let transition = manager
            .begin_tool_transition(root, tool.clone(), &CancelToken::none())
            .unwrap();
        let active = Some((revision, revision));
        manager
            .finish_tool_transition(root, TOOL, &transition, active)
            .unwrap();
    };
    (heard, read_facts)
}

/// Neither another client that holds nothing, nor a connection that was lost
/// and is back, lets the tools of a session go on.
#[test_case(true ; "while_another_client_looks")]
#[test_case(false ; "after_a_lost_connection")]
fn a_hold_counts_until_its_client_ends_it(another_looks: bool) {
    let leased = Leased::new();
    let (tx, _) = flume::unbounded();
    let events = hostless_handle(tx.clone(), tx);
    let sessions = SessionHost::default();
    let (_host, actions) = flume::unbounded();
    let end = HostEnd {
        events: events.clone(),
        ..HostEnd::from(actions)
    };
    let worker = ServedWorker::start(end.with_sessions(sessions.clone())).unwrap();
    let address = worker.address();
    let cable = Cable::to(address.port);
    let holding = cable.connect(address, FIRST);
    let other = Frontend::connect(address.clone(), SECOND, None).unwrap();
    let port = holding.port().knowing(events, sessions);
    let fixture = Fixture::on(&port, SessionServices::default());
    leased.bind(&fixture);
    let looking = another_looks
        .then(|| TypedClient::from(in_time(other.port().subscribe(SESSION.into())).unwrap()));
    let (heard, read_facts) = controlled_tool(&fixture.root);
    let synced = || {
        for client in looking.iter().chain([&fixture.client]) {
            client.sync().recv_timeout(HANG_GUARD).unwrap();
        }
    };
    let hears = |expected: ToolLifecycleTrigger| {
        assert_eq!(heard.recv_timeout(HANG_GUARD), Ok(expected.as_str()));
    };
    read_facts();
    fixture.client.hold(true);
    synced();
    fixture.prompt(FIRST, Some(0)).unwrap();
    fixture.running(FIRST);
    fixture.release.send(()).unwrap();
    hears(ToolLifecycleTrigger::Facts);
    read_facts();

    if !another_looks {
        cable.cut();
        cable.plug_in();
        let resumed = || in_time(fixture.client.next()).unwrap();
        while !matches!(resumed(), SessionNews::Resumed(_)) {}
    }
    synced();
    assert!(heard.is_empty(), "the client holds the session");
    fixture.client.hold(false);
    hears(ToolLifecycleTrigger::Idle);
}

#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn a_tool_hears_that_the_root_is_idle_once_nothing_holds_it(wire: bool) {
    let leased = Leased::new();
    let answers = AnswerRouter::default();
    let fixture = Fixture::with_services(
        wire,
        SessionServices {
            answers: answers.clone(),
            ..Default::default()
        },
    );
    leased.bind(&fixture);
    let (heard, read_facts) = controlled_tool(&fixture.root);
    let root = fixture.root.id();
    let hears = |expected: &str| {
        fixture.drive_until(|| !heard.is_empty());
        assert_eq!(heard.try_recv(), Ok(expected));
    };
    read_facts();
    fixture.client.hold(true);
    fixture.prompt(FIRST, Some(0)).unwrap();
    fixture.running(FIRST);
    fixture.release.send(()).unwrap();
    hears(ToolLifecycleTrigger::Facts.as_str());
    read_facts();
    fixture.input();
    assert!(heard.is_empty(), "the client holds the session");

    let ask = answers.register(root);
    fixture.client.hold(false);
    fixture.input();
    assert!(heard.is_empty(), "an agent waits for an answer");
    drop(ask);
    hears(ToolLifecycleTrigger::Idle.as_str());
    fixture.input();
    assert!(heard.is_empty(), "it hears of each turn once");
}

/// A subscribed session as raw protocol lines.
pub(super) struct Lines {
    pub(super) client: flume::Sender<String>,
    worker: flume::Receiver<String>,
    _host: flume::Sender<UiAction>,
}

impl Lines {
    pub(super) fn follow(source: SessionSource) -> Self {
        let (host, actions) = flume::unbounded::<UiAction>();
        let (client, from_client) = flume::unbounded();
        let (to_client, worker) = flume::unbounded();
        let sessions = SessionHost::default();
        sessions.serve(SESSION.into(), source);
        let end = HostEnd::from(actions).with_sessions(sessions);
        thread::spawn(move || {
            smol::block_on(Worker::with_lines(end, from_client, to_client).serve());
        });
        client
            .send(request(1, SUBSCRIBE, json!({ "session_id": SESSION })))
            .unwrap();
        let lines = Self {
            client,
            worker,
            _host: host,
        };
        lines.answer();
        lines
    }

    pub(super) fn next(&self) -> Message {
        let line = self.worker.recv_timeout(HANG_GUARD).unwrap();
        Message::decode(&line).unwrap()
    }

    /// The next {method}, with the methods sent before it.
    fn notified(&self, method: &str) -> (Vec<String>, Value) {
        let mut before = Vec::new();
        loop {
            match self.next() {
                Message::Notification(sent) if sent.method == method => {
                    return (before, sent.params);
                }
                Message::Notification(sent) => before.push(sent.method),
                Message::Request(_) | Message::Response(_) => {}
            }
        }
    }

    /// The next answer, with its request.
    fn response(&self) -> (i64, Value) {
        loop {
            if let Message::Response(response) = self.next() {
                let Some(RequestId::Number(id)) = response.id else {
                    panic!("an answer to nothing: {response:?}");
                };
                return (id, response.into_result().unwrap());
            }
        }
    }

    pub(super) fn answer(&self) -> Value {
        loop {
            if let Message::Response(response) = self.next() {
                return response.into_result().unwrap();
            }
        }
    }
}

pub(super) fn request(id: i64, method: &str, params: Value) -> String {
    json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params }).to_string()
}

/// The connection answers the hello itself.
#[test]
fn every_request_to_a_worker_is_known_to_it() {
    let requests = METHODS.iter().filter(|method| {
        method.is_request && matches!(method.route, Route::ToWorker | Route::ToSession)
    });
    for method in requests.filter(|method| method.name != HELLO) {
        let fixture = Fixture::new(false);
        let (_stream, raw) = flume::unbounded();
        let lines = Lines::follow(source(&fixture.root, raw));
        let line = request(2, method.name, json!({ "session_id": SESSION }));
        lines.client.send(line).unwrap();
        let outcome = loop {
            if let Message::Response(response) = lines.next() {
                break response.outcome;
            }
        };
        let is_unknown =
            matches!(&outcome, Outcome::Error(error) if error.code == METHOD_NOT_FOUND);
        assert!(!is_unknown, "{}", method.name);
    }
}

/// A notification has no answer. One without its params is refused by whoever
/// knows it, and passed over by whoever does not.
#[test]
fn every_notification_to_a_session_is_known_to_it() {
    let fixture = Fixture::new(false);
    let mut input = SessionInput::new(
        SESSION.into(),
        fixture.root.clone(),
        SessionServices::default(),
        Shared::default(),
    );
    let told = METHODS.iter().filter(|method| {
        !method.is_request && method.route == Route::ToSession && method.name != TOOL_BUF_RESYNC
    });
    for method in told {
        let empty = Notification::new(method.name, &()).unwrap();
        let known = input.notify(empty, &mut VecDeque::new());
        assert!(known.is_err(), "{}", method.name);
    }
}

#[test]
fn a_plain_acp_prompt_is_admitted_at_once_and_answered_when_its_turn_ends() {
    let fixture = Fixture::new(false);
    let (_stream, raw) = flume::unbounded();
    let lines = Lines::follow(source(&fixture.root, raw));
    let prompt = json!({ "sessionId": SESSION, "prompt": [{ "type": "text", "text": FIRST }] });
    let line = request(2, SESSION_PROMPT, prompt);
    lines.client.send(line).unwrap();
    let (before, _) = lines.notified(SESSION_ADMITTED);
    assert!(before.iter().any(|method| method == SESSION_INPUT));
    fixture.running(FIRST);
    fixture.release.send(()).unwrap();
    assert_eq!(lines.answer(), json!({ "stopReason": "end_turn" }));
}

/// Whoever sent it has it back, also if it would have gone in with the next step. One that the agent
/// began with is in the conversation.
#[test_case("queue" ; "that_waits_for_the_next_turn")]
#[test_case("join" ; "that_joined_the_turn")]
fn a_prompt_that_a_stop_throws_away_says_so(when: &str) {
    let fixture = Fixture::new(false);
    let (_stream, raw) = flume::unbounded();
    let lines = Lines::follow(source(&fixture.root, raw));
    for (id, text, when) in [(2, FIRST, "join"), (3, SECOND, when)] {
        let content = json!([{ "type": "text", "text": text }]);
        let meta = json!({ "when": when });
        let params = json!({ "sessionId": SESSION, "prompt": content, "_meta": meta });
        lines
            .client
            .send(request(id, SESSION_PROMPT, params))
            .unwrap();
        lines.notified(SESSION_ADMITTED);
    }
    fixture.running(FIRST);
    let params = json!({ "sessionId": SESSION });
    let cancel = json!({ "jsonrpc": "2.0", "method": SESSION_CANCEL, "params": params });
    lines.client.send(cancel.to_string()).unwrap();
    let mut answers = [lines.response(), lines.response()];
    answers.sort_by_key(|(id, _)| *id);
    let cancelled = |meta: Value| match meta {
        Value::Null => json!({ "stopReason": "cancelled" }),
        meta => json!({ "stopReason": "cancelled", "_meta": meta }),
    };
    assert_eq!(
        answers,
        [
            (2, cancelled(Value::Null)),
            (3, cancelled(json!({ "dropped": true })))
        ]
    );
}

/// Its sender left, as a phone does, so whoever stops the agent gets it. What another agent sent is
/// not for the user, and what a sender waits for comes back there.
#[test_case(SubmitWhen::Queue ; "that_waits_for_the_next_turn")]
#[test_case(SubmitWhen::Join ; "that_joined_the_turn")]
fn whoever_stops_gets_what_nobody_else_hears_of(when: SubmitWhen) {
    const BY_OTHERS: &str = "from another agent";
    const HEARD: &str = "its sender is here";
    let fixture = Fixture::new(false);
    let (_stream, raw) = flume::unbounded();
    let lines = Lines::follow(source(&fixture.root, raw));
    let prompt = |id: i64, text: &str| {
        let content = json!([{ "type": "text", "text": text }]);
        let meta = json!({ "when": "queue" });
        let params = json!({ "sessionId": SESSION, "prompt": content, "_meta": meta });
        lines
            .client
            .send(request(id, SESSION_PROMPT, params))
            .unwrap();
        lines.notified(SESSION_ADMITTED);
    };
    prompt(2, FIRST);
    fixture.running(FIRST);
    for (text, origin) in [(SECOND, TurnOrigin::User), (BY_OTHERS, TurnOrigin::Plugin)] {
        let admission = TurnAdmissionOptions {
            when: when.clone(),
            provenance: TurnProvenance {
                origin,
                ..Default::default()
            },
            ..Default::default()
        };
        let options = SubmitOptions {
            admission,
            ..Default::default()
        };
        let input = AgentInput::new(text.to_owned(), Vec::new());
        fixture.root.admit(input, options).unwrap();
    }
    prompt(3, HEARD);
    let params = json!({ "sessionId": SESSION });
    let cancel = json!({ "jsonrpc": "2.0", "method": SESSION_CANCEL, "params": params });
    lines.client.send(cancel.to_string()).unwrap();
    let (_, cancelled) = lines.notified(SESSION_CANCELLED);
    let dropped = cancelled["dropped"].as_array().unwrap().iter();
    let dropped: Vec<_> = dropped.map(|it| &it["removed"]["text"]).collect();
    assert_eq!(dropped, [SECOND]);
}

/// Two messages wait for one turn. Whoever took one of them out has it, so its
/// sender does not get it too when a stop drops the other one.
#[test_case(0 ; "the_first")]
#[test_case(1 ; "one_that_joined")]
fn a_message_that_was_taken_out_is_not_dropped_with_the_rest(taken: usize) {
    const WAITING: [i64; 2] = [3, 4];
    const REMOVAL: i64 = 5;
    let fixture = Fixture::new(false);
    let (_stream, raw) = flume::unbounded();
    let lines = Lines::follow(source(&fixture.root, raw));
    let prompt = |id: i64| {
        let content = json!([{ "type": "text", "text": FIRST }]);
        let params = json!({ "sessionId": SESSION, "prompt": content });
        let line = request(id, SESSION_PROMPT, params);
        lines.client.send(line).unwrap();
        lines.notified(SESSION_ADMITTED);
    };
    prompt(2);
    fixture.running(FIRST);
    let actor = fixture.root.actor().unwrap();
    actor.push_compact(1, None).unwrap();
    WAITING.into_iter().for_each(prompt);
    let waiting = actor.pending_submissions();
    let turns: Vec<_> = waiting.iter().map(|message| message.turn_id).collect();
    assert_eq!(turns, [waiting[0].turn_id; 2]);
    let remove = QueueRemoveParams {
        session_id: SESSION.into(),
        agent: fixture.root.id(),
        id: QueueEntryId::Submission(waiting[taken].id.0),
    };
    let line = request(REMOVAL, QUEUE_REMOVE, json!(remove));
    lines.client.send(line).unwrap();
    assert_eq!(lines.response().0, REMOVAL);

    let params = json!({ "sessionId": SESSION });
    let cancel = json!({ "jsonrpc": "2.0", "method": SESSION_CANCEL, "params": params });
    lines.client.send(cancel.to_string()).unwrap();
    let mut dropped = Vec::new();
    for _ in 0..3 {
        let (id, answer) = lines.response();
        if answer["_meta"]["dropped"] == true {
            dropped.push(id);
        }
    }
    assert_eq!(dropped, [WAITING[1 - taken]]);
}

#[test]
fn a_child_is_described_once_and_again_when_it_changed() {
    let fixture = Fixture::new(false);
    let (stream, raw) = flume::unbounded();
    let lines = Lines::follow(source(&fixture.root, raw));
    let agent_id = AgentId::generate();
    let described = [FIRST, FIRST, SECOND, SECOND].map(|name| {
        let info = SubagentInfo {
            agent_id,
            parent_agent_id: None,
            parent_tool_use_id: FIRST.into(),
            name: name.into(),
            prompt: Some(FIRST.into()),
            model: None,
            opts: None,
        };
        stream
            .send(Envelope {
                subagent: Some(info),
                ..event(AgentEvent::Nudge)
            })
            .unwrap();
        let (_, params) = lines.notified(SESSION_EVENT);
        params["subagent"].get("new").is_some()
    });
    assert_eq!(described, [true, false, true, false]);
}
