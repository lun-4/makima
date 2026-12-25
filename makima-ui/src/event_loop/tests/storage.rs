use std::sync::Arc;

use makima_storage::store::fault::FaultStore;
use makima_storage::store::{self, StoreStatus};
use test_case::test_case;

use super::bars::{BARS_PLUGIN, draw, load_builtins, publish, row};
use super::*;

/// Wide enough for the bar's items and a short refusal; a narrower bar
/// shrinks the refusal first.
const WIDTH: u16 = 200;
const OUTAGE_SINCE_MS: u64 = 1;
const STORAGE_DISCONNECTED: &str = "storage disconnected";
const NEW_SESSION_DISCONNECTED: &str = "storage disconnected: could not start a new session";

/// Runs {test} with the `bars` plugin drawing the bars.
fn with_bars(test: impl FnOnce(&mut EventLoop<'_>, &PluginHost)) {
    let mut harness = RuntimeHarness::new();
    load_builtins(&mut harness, &[BARS_PLUGIN]);
    run_event_loop_with_host(harness, |harness| harness.runtime(harness.session()), test);
}

/// The top bar, as the `bars` plugin draws it from the published views.
fn top_line(event_loop: &mut EventLoop<'_>, host: &PluginHost) -> String {
    publish(event_loop, host);
    let buffer = draw(&mut event_loop.sessions[0].app, WIDTH);
    row(&buffer, 0)
}

fn shows_outage(event_loop: &mut EventLoop<'_>, host: &PluginHost) -> bool {
    top_line(event_loop, host).contains(STORAGE_DISCONNECTED)
}

/// A tab opened, or put in place of another, during an outage starts with
/// the outage and its reason instead of looking connected.
#[test_case(false; "new_tab")]
#[test_case(true; "replacement")]
fn tab_opened_during_an_outage_shows_it(replace: bool) {
    const REFUSAL: &str = "protocol mismatch";
    with_event_loop(|event_loop| {
        let fault = Arc::new(FaultStore::new(event_loop.ctx.storage.store().unwrap()));
        event_loop.ctx.host().follow_store_for_test(fault.clone());
        fault.set_status(Some(StoreStatus::Disconnected {
            since_ms: OUTAGE_SINCE_MS,
        }));
        fault.set_refusal(Some(REFUSAL.into()));
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[0].ctx.worker.state().refusal.is_some()
        });
        let model = event_loop.ctx.model_slot.load().model.id.clone();
        let session = AppSession::new(model, &event_loop.ctx.workspace_cwd);
        let runtime = event_loop.ctx.spawn_runtime(session, None).unwrap();
        let idx = if replace {
            replace_runtime(event_loop, 0, runtime);
            0
        } else {
            event_loop.push_runtime(runtime)
        };

        let worker = event_loop.sessions[idx].app.worker.lock().unwrap();
        assert!(matches!(worker.storage, StoreStatus::Disconnected { .. }));
        assert_eq!(worker.refusal.as_deref(), Some(REFUSAL));
    });
}

/// A server that turns this makima away says why, and the bar shows it
/// until the store connects again.
#[test]
fn storage_refusal_shows_why_storage_is_disconnected() {
    const REFUSAL: &str = "storage token rejected";
    with_bars(|event_loop, host| {
        let fault = Arc::new(FaultStore::new(event_loop.ctx.storage.store().unwrap()));
        event_loop.ctx.host().follow_store_for_test(fault.clone());
        fault.set_status(Some(StoreStatus::Disconnected {
            since_ms: OUTAGE_SINCE_MS,
        }));
        fault.set_refusal(Some(REFUSAL.into()));
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[0].ctx.worker.state().refusal.is_some()
        });

        assert!(top_line(event_loop, host).contains(REFUSAL));

        fault.set_refusal(None);
        fault.set_status(None);
        pump_until(event_loop, |event_loop| {
            let worker = event_loop.sessions[0].ctx.worker.state();
            worker.storage == StoreStatus::Connected && worker.refusal.is_none()
        });

        assert!(!top_line(event_loop, host).contains(REFUSAL));
    });
}

#[test]
fn storage_status_transition_marks_dirty() {
    with_bars(|event_loop, host| {
        let fault = Arc::new(FaultStore::new(event_loop.ctx.storage.store().unwrap()));
        store::install(&event_loop.ctx.storage, fault.clone());
        event_loop.ctx.host().follow_store_for_test(fault.clone());
        assert!(!shows_outage(event_loop, host));

        fault.set_status(Some(StoreStatus::Disconnected {
            since_ms: OUTAGE_SINCE_MS,
        }));
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[0].ctx.worker.state().storage != StoreStatus::Connected
        });

        assert!(shows_outage(event_loop, host));

        fault.set_status(None);
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[0].ctx.worker.state().storage == StoreStatus::Connected
        });

        assert!(!shows_outage(event_loop, host));
    });
}

/// `/new` while the store is unreachable says which step failed, and leaves
/// the tab on its session with no other session stored.
#[test]
fn new_session_during_an_outage_says_why_and_leaves_the_tab() {
    with_saved_event_loop(|event_loop| {
        let storage = event_loop.ctx.storage.clone();
        let fault = Arc::new(FaultStore::new(storage.store().unwrap()));
        store::install(&storage, fault.clone());
        let old = event_loop.sessions[0].id();
        disconnect(&fault);

        event_loop.request_replacement(0, SessionReplacementKind::Reset);
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[0].app.phase == Phase::Live
        });

        let expected = NEW_SESSION_DISCONNECTED;
        let app = &event_loop.sessions[0].app;
        assert_eq!(app.notices().last(), Some(&Notice::error(expected)));
        assert_eq!(event_loop.sessions[0].id(), old);
        reconnect(&fault);
        let stored: Vec<_> = AppSession::list_all(&storage)
            .unwrap()
            .into_iter()
            .map(|summary| summary.id)
            .collect();
        assert_eq!(stored, [old]);
    });
}

fn disconnect(fault: &FaultStore) {
    fault.set_status(Some(StoreStatus::Disconnected {
        since_ms: OUTAGE_SINCE_MS,
    }));
    fault.fail_writes(Some(StoreError::Disconnected));
    fault.fail_reads(Some(StoreError::Disconnected));
}

fn reconnect(fault: &FaultStore) {
    fault.fail_writes(None);
    fault.fail_reads(None);
    fault.set_status(None);
}
