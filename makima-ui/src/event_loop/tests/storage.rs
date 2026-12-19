use std::sync::Arc;

use makima_storage::store::fault::FaultStore;
use makima_storage::store::{self, StoreStatus};
use test_case::test_case;

use super::super::lifecycle::NEW_SESSION_ACTION;
use super::super::runtime::disconnected_flash;
use super::bars::{BARS_PLUGIN, draw, load_builtins, publish, row};
use super::*;

/// Wide enough for the bar's items and a short refusal; a narrower bar
/// shrinks the refusal first.
const WIDTH: u16 = 200;
const OUTAGE_SINCE_MS: u64 = 1;
const STORAGE_DISCONNECTED: &str = "storage disconnected";

/// Runs {test} with the `bars` plugin drawing the bars.
fn with_bars(test: impl FnOnce(&mut EventLoop<'_>, &PluginHost)) {
    let mut harness = RuntimeHarness::new();
    load_builtins(&mut harness, &[BARS_PLUGIN]);
    run_event_loop_with_host(harness, |harness| harness.runtime(harness.session()), test);
}

/// The bottom bar, as the `bars` plugin draws it from the published views.
fn status_line(event_loop: &mut EventLoop<'_>, host: &PluginHost) -> String {
    publish(event_loop, host);
    let buffer = draw(&mut event_loop.sessions[0].app, WIDTH);
    row(&buffer, buffer.area.height - 1)
}

fn shows_outage(event_loop: &mut EventLoop<'_>, host: &PluginHost) -> bool {
    status_line(event_loop, host).contains(STORAGE_DISCONNECTED)
}

/// A tab opened, or put in place of another, during an outage starts with
/// the outage and its reason instead of looking connected.
#[test_case(false; "new_tab")]
#[test_case(true; "replacement")]
fn tab_opened_during_an_outage_shows_it(replace: bool) {
    const REFUSAL: &str = "protocol mismatch";
    with_event_loop(|event_loop| {
        let fault = Arc::new(FaultStore::new(event_loop.ctx.storage.store().unwrap()));
        watch_storage_status(fault.clone(), event_loop.internal_tx.clone());
        fault.set_status(Some(StoreStatus::Disconnected {
            since_ms: OUTAGE_SINCE_MS,
        }));
        fault.set_refusal(Some(REFUSAL.into()));
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[0].app.storage_refusal.is_some()
        });
        let session = event_loop.blank_seed(None).0;
        let idx = if replace {
            let prepared = event_loop.ctx.prepare_runtime(session).unwrap();
            event_loop.replace_prepared_runtime(0, prepared).unwrap();
            0
        } else {
            let runtime = event_loop.ctx.spawn_runtime(session, None).unwrap();
            event_loop.push_runtime(runtime)
        };

        let app = &event_loop.sessions[idx].app;
        assert!(matches!(
            app.storage_status,
            StoreStatus::Disconnected { .. }
        ));
        assert_eq!(app.storage_refusal.as_deref(), Some(REFUSAL));
    });
}

/// A server that turns this makima away says why, and the bar shows it
/// until the store connects again.
#[test]
fn storage_refusal_shows_why_storage_is_disconnected() {
    const REFUSAL: &str = "storage token rejected";
    with_bars(|event_loop, host| {
        let fault = Arc::new(FaultStore::new(event_loop.ctx.storage.store().unwrap()));
        watch_storage_status(fault.clone(), event_loop.internal_tx.clone());
        fault.set_status(Some(StoreStatus::Disconnected {
            since_ms: OUTAGE_SINCE_MS,
        }));
        fault.set_refusal(Some(REFUSAL.into()));
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[0].app.storage_refusal.is_some()
        });

        assert!(status_line(event_loop, host).contains(REFUSAL));

        fault.set_refusal(None);
        fault.set_status(None);
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[0].app.storage_status == StoreStatus::Connected
                && event_loop.sessions[0].app.storage_refusal.is_none()
        });

        assert!(!status_line(event_loop, host).contains(REFUSAL));
    });
}

#[test]
fn storage_status_transition_marks_dirty() {
    with_bars(|event_loop, host| {
        let fault = Arc::new(FaultStore::new(event_loop.ctx.storage.store().unwrap()));
        store::install(&event_loop.ctx.storage, fault.clone());
        watch_storage_status(fault.clone(), event_loop.internal_tx.clone());
        assert!(!shows_outage(event_loop, host));

        fault.set_status(Some(StoreStatus::Disconnected {
            since_ms: OUTAGE_SINCE_MS,
        }));
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[0].app.storage_status != StoreStatus::Connected
        });

        assert!(shows_outage(event_loop, host));

        fault.set_status(None);
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[0].app.storage_status == StoreStatus::Connected
        });

        assert!(!shows_outage(event_loop, host));
    });
}

/// `/new` while the store is unreachable says which step failed, and leaves
/// the tab on its session with no other session stored.
#[test]
fn new_session_during_an_outage_says_why_and_leaves_the_tab() {
    with_event_loop(|event_loop| {
        let storage = event_loop.ctx.storage.clone();
        let fault = Arc::new(FaultStore::new(storage.store().unwrap()));
        store::install(&storage, fault.clone());
        let old = event_loop.sessions[0].id();
        disconnect(&fault);
        let request = SessionReplacementRequest {
            session: AppSession::new(
                event_loop.ctx.model_slot.load().model.id.clone(),
                &event_loop.ctx.workspace_cwd,
            ),
            kind: SessionReplacementKind::Reset { ended_id: old },
            provider: None,
        };

        event_loop.request_replacement(0, request);
        pump_until(event_loop, |event_loop| {
            !event_loop.sessions[0].app.replacement_pending
        });

        let expected = disconnected_flash(NEW_SESSION_ACTION);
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

/// A new session whose activation met an outage stops its writer, so what
/// it could not publish never lands once the store is back.
#[test]
fn new_session_that_failed_to_publish_stops_its_writer() {
    const NEVER_STOPPED: &str = "the writer of an unpublished session kept retrying";
    with_event_loop(|event_loop| {
        let storage = event_loop.ctx.storage.clone();
        let fault = Arc::new(FaultStore::new(storage.store().unwrap()));
        store::install(&storage, fault.clone());
        let prepared = event_loop
            .ctx
            .prepare_runtime(event_loop.blank_seed(None).0)
            .unwrap();
        let writer = prepared.prepared.session().writer().unwrap();
        disconnect(&fault);

        assert!(prepared.activate(&event_loop.ctx.model_slot, None).is_err());

        let stopped = smol::block_on(or(async { writer.settle().await.is_err() }, async {
            smol::Timer::after(HANG_GUARD).await;
            false
        }));
        assert!(stopped, "{NEVER_STOPPED}");
        reconnect(&fault);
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
