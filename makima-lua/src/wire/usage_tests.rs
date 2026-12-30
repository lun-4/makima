use std::sync::Arc;

use makima_agent::actor::EffectiveAgentConfig;
use makima_agent::agent::RunSettings;
use makima_agent::session::SessionEventPump;
use makima_agent::test_util::MockBackend;
use makima_agent::tools::ToolRegistry;
use makima_agent::{ActorBackend, AgentLimits, AgentManagerHandle, AgentMode, AgentRef};
use makima_domain::id::SessionRef;
use makima_domain::{ModelId, ThinkingConfig};
use makima_providers::provider::{BoxFuture, Provider};
use makima_providers::{
    AgentError, Invocation, Message as ModelMessage, Model, ModelSettings, ProviderEvent,
    ProviderUsage, RequestDelivery, StreamResponse,
};
use serde_json::Value;

use super::*;
use crate::api::ui::bar::BarWriter;
use crate::bundle::BUNDLE;
use crate::provider_usage::ProviderSlot;
use crate::runtime::Request;
use crate::test_support::{HANG_GUARD, hostless_handle, poll_until};
use crate::{
    BarEntry, BarItem, BarReader, BarRow, BarScope, BarSide, NoticeLevel, ProviderUsageAck,
    ProviderUsageInvalidation, ProviderUsageReply, SessionSource, SessionView,
};

const PROBE: &str = "bar_probe";
const PROVIDER_ITEM: &str = "figures";
const STEADY_ITEM: &str = "steady";
const SESSION: &str = "session";
const OTHER_SESSION: &str = "other session";
const PROVIDER_CHANGED: &str = "ProviderChanged";
const PLAN: &str = "pro";
const READY: &str = "ready";
const MODEL: &str = "model";

/// A steady item, and a provider item that every usage change sets.
const PROBE_SOURCE: &str = r#"
assert(makima.ui.bar.set("steady", { bar = "bottom", side = "left", order = 1, content = "steady" }))
makima.usage.on_change(function(snapshot)
  assert(makima.ui.bar.set("figures", {
    bar = "bottom", side = "right", order = 1, provider_scoped = true, content = snapshot.status,
  }))
end)
"#;

/// Answers each quota fetch once the test sends a plan for it.
struct QuotaProvider(flume::Receiver<String>);

impl Provider for QuotaProvider {
    fn stream_message<'a>(
        &'a self,
        _: &'a Model,
        _: &'a [ModelMessage],
        _: &'a str,
        _: &'a Value,
        _: &'a flume::Sender<ProviderEvent>,
        _: ModelSettings,
        _: Option<&'a SessionRef>,
        _: &'a Invocation,
        _: RequestDelivery,
    ) -> BoxFuture<'a, Result<StreamResponse, AgentError>> {
        unreachable!("only quota is asked for")
    }

    fn fetch_usage(&self) -> BoxFuture<'_, Result<Option<ProviderUsage>, AgentError>> {
        Box::pin(async {
            Ok(self.0.recv_async().await.ok().map(|plan| ProviderUsage {
                plan: Some(plan),
                ..ProviderUsage::default()
            }))
        })
    }
}

/// A host that is only its request queue, with a client attached.
struct Fixture {
    host: flume::Sender<UiAction>,
    requests: flume::Receiver<Request>,
    bars: BarWriter,
    plans: flume::Sender<String>,
    provider: Arc<dyn Provider>,
    /// What {OTHER_SESSION} runs on.
    other: Arc<dyn Provider>,
    loopback: Loopback,
}

impl Fixture {
    fn new() -> Self {
        let (host, actions) = flume::unbounded();
        let (tx, requests) = flume::unbounded();
        let (bars, reader) = BarWriter::new();
        let surfaces = Surfaces {
            bars: reader,
            ..Surfaces::empty()
        };
        let end = HostEnd::new(actions, &surfaces, hostless_handle(tx.clone(), tx));
        let (plans, answers) = flume::unbounded();
        let loopback = Loopback::spawn(end).unwrap();
        let [provider, other] = [SESSION, OTHER_SESSION].map(|session| {
            let provider = tracked(QuotaProvider(answers.clone()));
            open(&loopback.port(), session, &provider);
            provider
        });
        Self {
            host,
            requests,
            bars,
            plans,
            provider,
            other,
            loopback,
        }
    }

    fn show(&self, session: &str) {
        show(&self.loopback.port(), session);
    }

    fn fetch(&self) -> flume::Receiver<ProviderUsageReply> {
        fetch(&self.host)
    }

    /// The provider change the host is told about next.
    fn next_invalidation(&self) -> ProviderUsageInvalidation {
        loop {
            if let Request::ProviderUsageChanged {
                invalidation: Some(invalidation),
                ..
            } = self.requests.recv_timeout(HANG_GUARD).unwrap()
            {
                return invalidation;
            }
        }
    }

    /// Every autocmd about a new provider the host was asked to fire so far.
    /// The marker proves that the worker is done with the calls before it.
    fn provider_changes(&self) -> usize {
        const MARKER: &str = "Marker";
        self.loopback.port().fire_autocmd(MARKER, Value::Null);
        let mut changes = 0;
        loop {
            if let Request::FireAutocmd { event, .. } =
                self.requests.recv_timeout(HANG_GUARD).unwrap()
            {
                match event.as_str() {
                    PROVIDER_CHANGED => changes += 1,
                    MARKER => return changes,
                    _ => {}
                }
            }
        }
    }

    fn acknowledge(&self, invalidation: ProviderUsageInvalidation) {
        self.host
            .send(UiAction::ProviderUsageAck(ProviderUsageAck {
                invalidation,
                bar_generation: 0,
            }))
            .unwrap();
        // What the client gets after it has seen the bars of before.
        self.host
            .send(UiAction::Notice {
                text: PROBE.into(),
                level: NoticeLevel::Info,
            })
            .unwrap();
        let shown = self.loopback.actions().recv_timeout(HANG_GUARD).unwrap();
        assert!(matches!(shown, UiAction::Notice { .. }));
    }
}

fn tracked(provider: QuotaProvider) -> Arc<dyn Provider> {
    let model = Model::from_id(ModelId::new(PROBE, MODEL));
    let (slot, _) = ProviderSlot::new(model, Arc::new(provider));
    slot.load().provider.clone()
}

fn log_in(provider: &Arc<dyn Provider>) {
    smol::block_on(provider.reload_auth()).unwrap();
}

fn open(port: &LuaPort, session: &str, provider: &Arc<dyn Provider>) {
    let config = EffectiveAgentConfig::new(
        RunSettings {
            provider: Arc::clone(provider),
            model: Model::from_id(ModelId::new(PROBE, MODEL)),
            thinking: ThinkingConfig::default(),
            fast: false,
            workflow: false,
        },
        AgentMode::Build,
    );
    let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
    let root: AgentRef = smol::block_on(manager.create_root_with_config(
        Some(config),
        Vec::new(),
        None,
        |_| Ok::<Box<dyn ActorBackend>, String>(Box::new(MockBackend::STRICT)),
    ))
    .unwrap();
    let events = SessionEventPump::new(flume::unbounded().1);
    port.serve_for_test(session.into(), SessionSource::new(root, &events));
}

fn show(port: &LuaPort, session: &str) {
    port.publish_views(vec![FrontendSession {
        view: Arc::new(SessionView {
            session_id: session.into(),
            focused: true,
            ..SessionView::default()
        }),
        agents: Vec::new(),
    }]);
}

fn fetch(host: &flume::Sender<UiAction>) -> flume::Receiver<ProviderUsageReply> {
    let (reply_tx, reply) = flume::bounded(1);
    host.send(UiAction::UsageFetch {
        force: false,
        reply_tx,
    })
    .unwrap();
    reply
}

fn entry(id: &str, side: BarSide, provider_scoped: bool) -> Arc<BarEntry> {
    Arc::new(BarEntry {
        handle: 0,
        plugin: PROBE.into(),
        id: id.into(),
        clickable: false,
        item: BarItem {
            bar: BarRow::Bottom,
            side,
            order: 1,
            content: Vec::new(),
            shorter: Vec::new(),
            priority: 0,
            truncate: None,
            min_width: 0,
            joined: false,
            pinned: false,
            over_tasks: false,
            scope: BarScope::Global,
            provider_scoped,
        },
    })
}

/// Every item the client has, and the ones it shows now.
fn items(bars: &BarReader) -> (Vec<String>, Vec<String>) {
    let bars = bars.load_full();
    let ids = |hide_scoped: bool| {
        bars.items
            .iter()
            .filter(|entry| !(hide_scoped && entry.item.provider_scoped))
            .map(|entry| entry.id.clone())
            .collect()
    };
    (ids(false), ids(bars.provider_stale))
}

fn owned(ids: &[&str]) -> Vec<String> {
    ids.iter().map(|id| (*id).to_owned()).collect()
}

#[test]
fn provider_change_hides_only_provider_scoped_items_until_ack() {
    let fixture = Fixture::new();
    let shown = fixture.loopback.surfaces().bars;
    let suppressed = || shown.load_full().provider_stale;
    fixture.show(SESSION);
    assert_eq!(fixture.provider_changes(), 0);
    log_in(&fixture.provider);
    let ack = fixture.next_invalidation();
    fixture.bars.publish(vec![
        entry(PROVIDER_ITEM, BarSide::Right, true),
        entry(STEADY_ITEM, BarSide::Left, false),
    ]);

    fixture.acknowledge(ProviderUsageInvalidation(ack.0 + 1));
    assert!(suppressed(), "another change's ack");
    let both = owned(&[PROVIDER_ITEM, STEADY_ITEM]);
    assert_eq!(items(&shown), (both.clone(), owned(&[STEADY_ITEM])));

    fixture.acknowledge(ack);
    assert!(!suppressed());
    assert_eq!(items(&shown), (both.clone(), both));
}

/// A real plugin host acknowledges by itself once its callbacks have run.
#[test]
fn plugins_catch_up_with_a_provider_change() {
    let host = PluginHost::new(BUNDLE, Arc::new(ToolRegistry::new())).unwrap();
    host.load_source(PROBE, PROBE_SOURCE).unwrap();
    let loopback = Loopback::spawn(&host).unwrap();
    let shown = loopback.surfaces().bars;
    let (_plans, answers) = flume::unbounded();
    let provider = tracked(QuotaProvider(answers));
    let port = loopback.port();
    open(&port, SESSION, &provider);
    show(&port, SESSION);
    port.sync().unwrap().recv_timeout(HANG_GUARD).unwrap();
    log_in(&provider);
    let both = owned(&[PROVIDER_ITEM, STEADY_ITEM]);
    poll_until("the provider item to show", || {
        (items(&shown) == (both.clone(), both.clone())).then_some(())
    });
}

/// The worker hears of a login by itself: no client says a word about it.
#[test]
fn only_a_provider_change_within_a_session_is_announced() {
    let fixture = Fixture::new();
    fixture.show(SESSION);
    assert_eq!(fixture.provider_changes(), 0, "the first provider");
    fixture.show(SESSION);
    assert_eq!(fixture.provider_changes(), 0, "the same provider");
    fixture.show(OTHER_SESSION);
    assert_eq!(fixture.provider_changes(), 0, "another session's provider");
    log_in(&fixture.provider);
    log_in(&fixture.other);
    fixture.next_invalidation();
    assert_eq!(fixture.provider_changes(), 1, "only the focused session's");
}

#[test]
fn a_fetch_before_the_first_session_waits_for_it() {
    let fixture = Fixture::new();
    let reply = fixture.fetch();
    fixture.show(SESSION);
    fixture.plans.send(PLAN.into()).unwrap();
    let usage = reply.recv_timeout(HANG_GUARD).unwrap().unwrap();
    assert_eq!(usage.plan.as_deref(), Some(PLAN));
}

/// Neither a fetch still running when the client leaves nor a later one
/// needs it.
#[test]
fn usage_is_answered_after_the_client_left() {
    let fixture = Fixture::new();
    fixture.show(SESSION);
    let running = fixture.fetch();
    let Fixture {
        host,
        requests: _requests,
        plans,
        loopback,
        ..
    } = fixture;
    drop(loopback);
    for reply in [running, fetch(&host)] {
        plans.send(PLAN.into()).unwrap();
        let usage = reply.recv_timeout(HANG_GUARD).unwrap().unwrap();
        assert_eq!(usage.status, READY);
        assert_eq!(usage.plan.as_deref(), Some(PLAN));
    }
}
