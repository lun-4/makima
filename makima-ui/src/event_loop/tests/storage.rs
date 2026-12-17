use std::sync::Arc;

use makima_storage::store::fault::FaultStore;
use makima_storage::store::{self, StoreStatus};
use ratatui::Terminal;
use ratatui::backend::TestBackend;

use super::*;
use crate::components::status_bar::STORAGE_DISCONNECTED_LABEL;

const WIDTH: u16 = 120;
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
