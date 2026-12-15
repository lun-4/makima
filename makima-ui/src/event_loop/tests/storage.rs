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

fn shows_outage(event_loop: &mut EventLoop<'_>) -> bool {
    let mut terminal = Terminal::new(TestBackend::new(WIDTH, HEIGHT)).unwrap();
    terminal
        .draw(|frame| event_loop.sessions[0].app.view(frame))
        .unwrap();
    crate::components::buffer_text(terminal.backend().buffer()).contains(STORAGE_DISCONNECTED_LABEL)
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
