use std::cell::OnceCell;

use super::*;
use crate::app::App;
use makima_lua::{BarEntry, ProviderUsageAck, ProviderUsageInvalidation};

const PROBE: &str = "bar_probe";
const PROVIDER_ITEM: &str = "figures";
const STEADY_ITEM: &str = "steady";

/// A steady item, and a provider item that every usage change sets.
const PROBE_SOURCE: &str = r#"
assert(makima.ui.bar.set("steady", { bar = "bottom", side = "left", order = 1, content = "steady" }))
makima.usage.on_change(function(snapshot)
  assert(makima.ui.bar.set("figures", {
    bar = "bottom", side = "right", order = 1, provider_scoped = true, content = snapshot.status,
  }))
end)
"#;

/// Every item in the app's snapshot, and the ones it shows now.
fn items(app: &mut App) -> (Vec<String>, Vec<String>) {
    let _ = app.reconcile_bar();
    let suppressed = app.suppress_provider_items.load(Ordering::Acquire);
    let items = &app.bar.get().unwrap().items;
    let ids = |shown: fn(&BarEntry, bool) -> bool| {
        items
            .iter()
            .filter(|entry| shown(entry, suppressed))
            .map(|entry| entry.id.clone())
            .collect()
    };
    (
        ids(|_, _| true),
        ids(|entry, suppressed| !(suppressed && entry.item.provider_scoped)),
    )
}

fn owned(ids: &[&str]) -> Vec<String> {
    ids.iter().map(|id| (*id).to_owned()).collect()
}

#[test]
fn provider_change_hides_only_provider_scoped_items_until_ack() {
    let actions = OnceCell::new();
    with_event_loop_runtime(
        |harness| {
            harness._host.load_source(PROBE, PROBE_SOURCE).unwrap();
            actions.set(harness._host.ui_action_rx()).unwrap();
            harness.runtime(harness.session())
        },
        |event_loop| {
            let suppressed = |event_loop: &EventLoop<'_>| {
                event_loop.sessions[0]
                    .app
                    .suppress_provider_items
                    .load(Ordering::Acquire)
            };
            event_loop.handle_provider_change();
            assert!(suppressed(event_loop));
            let ack = loop {
                if let UiAction::ProviderUsageAck(ack) =
                    actions.get().unwrap().recv_timeout(HANG_GUARD).unwrap()
                {
                    break ack;
                }
            };
            let both = owned(&[PROVIDER_ITEM, STEADY_ITEM]);
            assert_eq!(
                items(&mut event_loop.sessions[0].app),
                (both.clone(), owned(&[STEADY_ITEM]))
            );

            event_loop.handle_provider_usage_ack(ProviderUsageAck {
                invalidation: ProviderUsageInvalidation(ack.invalidation.0 + 1),
                ..ack
            });
            assert!(suppressed(event_loop), "another change's ack");

            event_loop.handle_provider_usage_ack(ack);
            assert!(!suppressed(event_loop));
            assert_eq!(items(&mut event_loop.sessions[0].app), (both.clone(), both));
        },
    );
}
