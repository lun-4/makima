use std::sync::Arc;

use makima_agent::test_util::MockBackend;
use makima_agent::tools::ToolRegistry;
use makima_agent::{AgentLimits, AgentManagerHandle};
use makima_domain::ModelId;
use makima_domain::id::SessionRef;
use makima_providers::provider::{BoxFuture, Provider};
use makima_providers::{
    AgentError, Invocation, Message as ModelMessage, Model, ModelSettings, ProviderEvent,
    ProviderUsage, RequestDelivery, StreamResponse,
};
use serde_json::Value;

use super::*;
use crate::api::ui::bar::BarWriter;
use crate::bundle::BUNDLE;
use crate::provider_usage::{
    ProviderAuthGeneration, ProviderIdentity, ProviderInstanceGeneration, UsageSource,
};
use crate::runtime::Request;
use crate::test_support::{HANG_GUARD, hostless_handle, poll_until};
use crate::{
    BarEntry, BarItem, BarReader, BarRow, BarScope, BarSide, NoticeLevel, ProviderUsageAck,
    ProviderUsageInvalidation, ProviderUsageReply, SessionView,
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
    manager: AgentManagerHandle,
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
        Self {
            host,
            requests,
            bars,
            plans,
            provider: Arc::new(QuotaProvider(answers)),
            manager: manager(),
            loopback: Loopback::spawn(end).unwrap(),
        }
    }

    fn show(&self, session: &str, instance: u64) {
        let source = source(Arc::clone(&self.provider), instance);
        self.loopback
            .port()
            .publish_views(vec![frontend_session(session, &self.manager, source)]);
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

fn manager() -> AgentManagerHandle {
    let manager = AgentManagerHandle::new(AgentLimits::default()).unwrap();
    smol::block_on(manager.create_root(Vec::new(), None, Box::new(MockBackend::STRICT))).unwrap();
    manager
}

fn source(provider: Arc<dyn Provider>, instance: u64) -> UsageSource {
    UsageSource {
        provider,
        identity: ProviderIdentity::new(
            ProviderInstanceGeneration(instance),
            ProviderAuthGeneration(0),
        ),
        model: ModelId::new(PROBE, MODEL),
        display_name: PROBE.into(),
    }
}

fn frontend_session(
    session: &str,
    manager: &AgentManagerHandle,
    provider: UsageSource,
) -> FrontendSession {
    FrontendSession {
        view: Arc::new(SessionView {
            session_id: session.into(),
            focused: true,
            ..SessionView::default()
        }),
        agents: Vec::new(),
        manager: manager.clone(),
        provider,
        runtime: 0,
    }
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
            priority: 0,
            truncate: None,
            min_width: 0,
            pinned: false,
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
    fixture.show(SESSION, 0);
    fixture.show(SESSION, 1);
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
    let provider: Arc<dyn Provider> = Arc::new(QuotaProvider(answers));
    let manager = manager();
    for instance in 0..2 {
        loopback.port().publish_views(vec![frontend_session(
            SESSION,
            &manager,
            source(Arc::clone(&provider), instance),
        )]);
    }
    let both = owned(&[PROVIDER_ITEM, STEADY_ITEM]);
    poll_until("the provider item to show", || {
        (items(&shown) == (both.clone(), both.clone())).then_some(())
    });
}

#[test]
fn only_a_provider_change_within_a_session_is_announced() {
    let fixture = Fixture::new();
    fixture.show(SESSION, 0);
    assert_eq!(fixture.provider_changes(), 0, "the first provider");
    fixture.show(SESSION, 0);
    assert_eq!(fixture.provider_changes(), 0, "the same provider");
    fixture.show(OTHER_SESSION, 1);
    assert_eq!(fixture.provider_changes(), 0, "another session's provider");
    fixture.show(OTHER_SESSION, 2);
    assert_eq!(fixture.provider_changes(), 1);
}

#[test]
fn a_fetch_before_the_first_session_waits_for_it() {
    let fixture = Fixture::new();
    let reply = fixture.fetch();
    fixture.show(SESSION, 0);
    fixture.plans.send(PLAN.into()).unwrap();
    let usage = reply.recv_timeout(HANG_GUARD).unwrap().unwrap();
    assert_eq!(usage.plan.as_deref(), Some(PLAN));
}

/// Neither a fetch still running when the client leaves nor a later one
/// needs it.
#[test]
fn usage_is_answered_after_the_client_left() {
    let fixture = Fixture::new();
    fixture.show(SESSION, 0);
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
