use std::sync::Arc;

use makima_storage::store::fault::FaultStore;
use makima_storage::store::{self, StoreStatus};
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use test_case::test_case;

use super::*;
use crate::components::status_bar::STORAGE_DISCONNECTED_LABEL;

/// Wide enough for the chips and a short refusal; a narrower bar shrinks
/// the refusal first.
const WIDTH: u16 = 200;
const HEIGHT: u16 = 12;
const OUTAGE_SINCE_MS: u64 = 1;

fn status_line(event_loop: &mut EventLoop<'_>) -> String {
    let mut terminal = Terminal::new(TestBackend::new(WIDTH, HEIGHT)).unwrap();
    terminal
        .draw(|frame| event_loop.sessions[0].app.view(frame))
        .unwrap();
    crate::components::buffer_text(terminal.backend().buffer())
}

fn shows_outage(event_loop: &mut EventLoop<'_>) -> bool {
    status_line(event_loop).contains(STORAGE_DISCONNECTED_LABEL)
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

        assert!(status_line(event_loop).contains(REFUSAL));

        fault.set_refusal(None);
        fault.set_status(None);
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[0].app.storage_status == StoreStatus::Connected
                && event_loop.sessions[0].app.storage_refusal.is_none()
        });

        assert!(!status_line(event_loop).contains(REFUSAL));
    });
}

#[test]
fn storage_status_transition_marks_dirty() {
    with_event_loop(|event_loop| {
        let fault = Arc::new(FaultStore::new(event_loop.ctx.storage.store().unwrap()));
        store::install(&event_loop.ctx.storage, fault.clone());
        watch_storage_status(fault.clone(), event_loop.internal_tx.clone());
        assert!(!shows_outage(event_loop));

        fault.set_status(Some(StoreStatus::Disconnected {
            since_ms: OUTAGE_SINCE_MS,
        }));
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[0].app.storage_status != StoreStatus::Connected
        });

        assert!(shows_outage(event_loop));

        fault.set_status(None);
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[0].app.storage_status == StoreStatus::Connected
        });

        assert!(!shows_outage(event_loop));
    });
}
