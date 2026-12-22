//! Input over the loopback and over the direct link that fixtures use.

use std::sync::Arc;

use futures_lite::future::or;
use makima_agent::actor::ActorHistory;
use makima_agent::manager::{ResidentAgent, SpawnPublication, SpawnRestoration};
use makima_agent::session::SessionEventPump;
use makima_agent::test_util::MockBackend;
use makima_agent::{
    ActorBackend, ActorWorkIdentity, ActorWorkKind, AgentActorHandle, AgentEvent, AgentId,
    AgentInput, AgentLimits, AgentManagerHandle, AgentMode, AgentRef, BackendResult,
    CompactionOutcome, DoneReason, EffectiveAgentConfig, Envelope, ImageMediaType, ImageSource,
    ModeId, ModeRegistry, RunSettings, SessionMailbox, SubagentInfo, TurnContext, TurnFailure,
    TurnFailureKind, TurnOutcome, WorkKind,
};
use makima_domain::ModelId;
use makima_domain::id::MakimaId;
use makima_protocol::acp::SESSION_PROMPT;
use makima_protocol::method::{SESSION_ADMITTED, SESSION_EVENT, SESSION_INPUT, SUBSCRIBE};
use makima_providers::provider::{BoxFuture, unconfigured};
use makima_providers::{Model, TokenUsage};
use makima_storage::StateDir;
use makima_storage::plugin_session::PluginSession;
use makima_storage::session_lock;
use makima_storage::session_state::{StoredAgentSpec, StoredModeCeiling};
use serde_json::{Value, json};
use test_case::test_case;

use super::session::SessionSources;
use super::*;
use crate::test_support::{HANG_GUARD, hostless_handle};
use crate::{
    Admission, AgentLifecycle, InputState, PromptWhen, QueueEntryKind, SessionNews,
    SessionServices, SessionSource, ShellNews, TurnStatus,
};

const SESSION: &str = "session";
const FIRST: &str = "first";
const SECOND: &str = "second";
const COMPACT: &str = "/compact";
const IMAGE: &str = "aW1hZ2U=";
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
    client: SessionClient,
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
        let client = smol::block_on(port.open_session(SESSION.into(), source)).unwrap();
        Self {
            client,
            actor: root.actor().unwrap(),
            root,
            stream,
            entered,
            release,
            _loopback: loopback,
        }
    }

    /// Typed by a user whose client showed run {shown} last, or shows one now.
    fn prompt(&self, text: &str, shown: Option<u64>) -> Result<Admission, String> {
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

fn until(client: &SessionClient, agent: AgentId, done: impl Fn(&InputState) -> bool) {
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

#[test]
fn a_prompt_behind_a_compaction_starts_nothing() {
    let fixture = Fixture::new(true);
    let incarnation = fixture.root.incarnation().unwrap();
    fixture.client.compact(incarnation, None).unwrap();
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
    let client = smol::block_on(SessionClient::direct(SESSION.into(), source)).unwrap();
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
    let error = fixture.client.prompt(typed(stranger, FIRST)).unwrap_err();
    assert!(error.contains(&stranger.to_string()), "{error}");
    let mut stale = fixture.root.incarnation().unwrap();
    stale.reservation += 1;
    let refused = fixture.client.prompt(Prompt {
        incarnation: Some(stale.clone()),
        ..typed(fixture.root.id(), FIRST)
    });
    assert!(refused.is_err(), "another activation took over");
    assert!(fixture.client.compact(stale, None).is_err());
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
                ..event(AgentEvent::ToolExecutionStart { id: id.into() })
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
    let removed = fixture.client.remove_queued(root, entry.id);
    assert_eq!(removed, Some(entry.clone()));
    assert!(fixture.client.input(root).unwrap().queue.is_empty());
    assert_eq!(fixture.client.remove_queued(root, entry.id), None);
}

#[test]
fn an_entry_consumed_before_its_removal_stays_consumed() {
    let fixture = Fixture::new(true);
    fixture.prompt(FIRST, Some(0)).unwrap();
    fixture.running(FIRST);
    fixture.queue(SECOND);
    let entry = fixture.input().queue[0].id;
    fixture.release.send(()).unwrap();
    fixture.running(SECOND);
    let removed = fixture.client.remove_queued(fixture.root.id(), entry);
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
    in_time(fixture.client.wake(id)).unwrap();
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
fn drafts_and_titles_reach_the_journal(wire: bool) {
    let Fixture { client, .. } = &Fixture::new(wire);
    client.set_draft(Some(FIRST.into()));
    client.set_title(SECOND.into());
    let projection = client.projection().unwrap();
    assert_eq!(projection.draft(), Some(FIRST));
    assert_eq!(projection.title(), SECOND);
    client.set_draft(None);
    let _ = client.sync().recv();
    assert_eq!(client.projection().unwrap().draft(), None);
}

/// Nobody typed what a plugin tells the agent, so it must not read as a prompt.
#[test_case(false; "direct")]
#[test_case(true; "loopback")]
fn a_mailbox_run_reads_its_messages_as_observations(wire: bool) {
    let dir = tempfile::tempdir().unwrap();
    let id = MakimaId::generate();
    let lease = session_lock::claim(&StateDir::from_path(dir.path().into()), &id)
        .unwrap()
        .unwrap();
    let mailbox = SessionMailbox::new(id);
    let fixture = Fixture::with_services(
        wire,
        SessionServices {
            mailbox: Some(mailbox.clone()),
            ..Default::default()
        },
    );
    let binding = PluginSession::new(id, lease.publication_guard()).unwrap();
    fixture.root.manager().bind_plugin_session(binding);
    mailbox.push(FIRST.into(), true);
    fixture.input();
    let input = fixture.running("");
    let [told] = input.preamble.as_slice() else {
        panic!("expected one message, got {}", input.preamble.len());
    };
    assert!(told.is_observation());
    assert_eq!(told.user_text(), Some(FIRST));
}

/// A subscribed session as raw protocol lines.
pub(super) struct Lines {
    pub(super) client: flume::Sender<ClientPacket>,
    worker: flume::Receiver<Packet>,
    _host: flume::Sender<UiAction>,
}

impl Lines {
    pub(super) fn follow(source: SessionSource) -> Self {
        let (host, actions) = flume::unbounded::<UiAction>();
        let (client, from_client) = flume::unbounded();
        let (to_client, worker) = flume::unbounded();
        thread::spawn(move || {
            smol::block_on(Worker::new(actions, from_client, to_client).serve());
        });
        let subscribe = ClientPacket::Line {
            line: request(1, SUBSCRIBE, json!({ "session_id": SESSION })),
            attached: Some(Attached::Streams(Box::new(SessionSources::new(source)))),
        };
        client.send(subscribe).unwrap();
        let lines = Self {
            client,
            worker,
            _host: host,
        };
        lines.answer();
        lines
    }

    pub(super) fn next(&self) -> Message {
        loop {
            if let Packet::Line(line) = self.worker.recv_timeout(HANG_GUARD).unwrap() {
                return Message::decode(&line).unwrap();
            }
        }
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

#[test]
fn a_plain_acp_prompt_is_admitted_at_once_and_answered_when_its_turn_ends() {
    let fixture = Fixture::new(false);
    let (_stream, raw) = flume::unbounded();
    let lines = Lines::follow(source(&fixture.root, raw));
    let prompt = json!({ "sessionId": SESSION, "prompt": [{ "type": "text", "text": FIRST }] });
    let line = request(2, SESSION_PROMPT, prompt);
    lines.client.send(line.into()).unwrap();
    let (before, _) = lines.notified(SESSION_ADMITTED);
    assert!(before.iter().any(|method| method == SESSION_INPUT));
    fixture.running(FIRST);
    fixture.release.send(()).unwrap();
    assert_eq!(lines.answer(), json!({ "stopReason": "end_turn" }));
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
            cancel: None,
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
