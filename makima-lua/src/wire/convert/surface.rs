//! Whole snapshots: bars, toasts, keymaps and hints.

use std::sync::Arc;
use std::time::Duration;

use makima_protocol::{key, status};

use super::action::millis;
use super::key::{terminal_key, wire_key};
use super::line::{snapshot_line, span_style, wire_line, wire_style};
use crate::{
    BarEntry, BarItem, BarRow, BarScope, BarSide, BarSnapshot, BarSpan, BarSpanKind, BarTruncate,
    HintSnapshot, KeymapEntry, KeymapRhs, KeymapSnapshot, ToastEntry, ToastEvent, ToastScope,
    ToastSnapshot, ToastSpec,
};
use crossterm::event::KeyEvent;

mirror_enum!(BarRow, status::BarRow { Top, Bottom });
mirror_enum!(BarSide, status::BarSide { Left, Right });
mirror_enum!(BarTruncate, status::BarTruncate { Start, End });

impl From<&BarSnapshot> for status::BarSnapshot {
    fn from(snapshot: &BarSnapshot) -> Self {
        let BarSnapshot {
            items,
            generation,
            provider_stale,
        } = snapshot;
        Self {
            items: items.iter().map(|entry| entry.as_ref().into()).collect(),
            generation: *generation,
            provider_stale: *provider_stale,
        }
    }
}

impl From<status::BarSnapshot> for BarSnapshot {
    fn from(snapshot: status::BarSnapshot) -> Self {
        let status::BarSnapshot {
            items,
            generation,
            provider_stale,
        } = snapshot;
        Self {
            items: items
                .into_iter()
                .map(|entry| Arc::new(entry.into()))
                .collect(),
            generation,
            provider_stale,
        }
    }
}

impl From<&BarEntry> for status::BarEntry {
    fn from(entry: &BarEntry) -> Self {
        let BarEntry {
            handle,
            plugin,
            id,
            clickable,
            item,
        } = entry;
        Self {
            handle: *handle,
            plugin: plugin.to_string(),
            id: id.clone(),
            clickable: *clickable,
            item: item.into(),
        }
    }
}

impl From<status::BarEntry> for BarEntry {
    fn from(entry: status::BarEntry) -> Self {
        let status::BarEntry {
            handle,
            plugin,
            id,
            clickable,
            item,
        } = entry;
        Self {
            handle,
            plugin: plugin.into(),
            id,
            clickable,
            item: item.into(),
        }
    }
}

fn wire_spans(spans: &[BarSpan]) -> Vec<status::BarSpan> {
    spans.iter().map(Into::into).collect()
}

fn spans(spans: Vec<status::BarSpan>) -> Vec<BarSpan> {
    spans.into_iter().map(Into::into).collect()
}

impl From<&BarItem> for status::BarItem {
    fn from(item: &BarItem) -> Self {
        let BarItem {
            bar,
            side,
            order,
            content,
            shorter,
            priority,
            truncate,
            min_width,
            joined,
            pinned,
            over_tasks,
            scope,
            provider_scoped,
        } = item;
        Self {
            bar: (*bar).into(),
            side: (*side).into(),
            order: *order,
            content: wire_spans(content),
            shorter: shorter.iter().map(|spans| wire_spans(spans)).collect(),
            priority: *priority,
            truncate: truncate.map(Into::into),
            min_width: *min_width,
            joined: *joined,
            pinned: *pinned,
            over_tasks: *over_tasks,
            scope: scope.into(),
            provider_scoped: *provider_scoped,
        }
    }
}

impl From<status::BarItem> for BarItem {
    fn from(item: status::BarItem) -> Self {
        let status::BarItem {
            bar,
            side,
            order,
            content,
            shorter,
            priority,
            truncate,
            min_width,
            joined,
            pinned,
            over_tasks,
            scope,
            provider_scoped,
        } = item;
        Self {
            bar: bar.into(),
            side: side.into(),
            order,
            content: spans(content),
            shorter: shorter.into_iter().map(spans).collect(),
            priority,
            truncate: truncate.map(Into::into),
            min_width,
            joined,
            pinned,
            over_tasks,
            scope: scope.into(),
            provider_scoped,
        }
    }
}

impl From<&BarScope> for status::BarScope {
    fn from(scope: &BarScope) -> Self {
        match scope {
            BarScope::Global => Self::Global,
            BarScope::Session(id) => Self::Session(id.clone()),
            BarScope::Agent(id) => Self::Agent(*id),
        }
    }
}

impl From<status::BarScope> for BarScope {
    fn from(scope: status::BarScope) -> Self {
        match scope {
            status::BarScope::Global => Self::Global,
            status::BarScope::Session(id) => Self::Session(id),
            status::BarScope::Agent(id) => Self::Agent(id),
        }
    }
}

impl From<&BarSpan> for status::BarSpan {
    fn from(span: &BarSpan) -> Self {
        let BarSpan {
            kind,
            style,
            bold,
            dim,
            id,
        } = span;
        Self {
            kind: match kind {
                BarSpanKind::Text(text) => status::BarSpanKind::Text(text.clone()),
                BarSpanKind::Spinner => status::BarSpanKind::Spinner,
                BarSpanKind::CountdownTo(at) => status::BarSpanKind::CountdownTo(*at),
                BarSpanKind::ElapsedSince(at) => status::BarSpanKind::ElapsedSince(*at),
            },
            style: wire_style(style),
            bold: *bold,
            dim: *dim,
            id: id.clone(),
        }
    }
}

impl From<status::BarSpan> for BarSpan {
    fn from(span: status::BarSpan) -> Self {
        let status::BarSpan {
            kind,
            style,
            bold,
            dim,
            id,
        } = span;
        Self {
            kind: match kind {
                status::BarSpanKind::Text(text) => BarSpanKind::Text(text),
                status::BarSpanKind::Spinner => BarSpanKind::Spinner,
                status::BarSpanKind::CountdownTo(at) => BarSpanKind::CountdownTo(at),
                status::BarSpanKind::ElapsedSince(at) => BarSpanKind::ElapsedSince(at),
            },
            style: span_style(&style),
            bold,
            dim,
            id,
        }
    }
}

impl From<&ToastSnapshot> for status::ToastSnapshot {
    fn from(snapshot: &ToastSnapshot) -> Self {
        let ToastSnapshot {
            entries,
            generation,
        } = snapshot;
        Self {
            entries: entries.iter().map(|entry| entry.as_ref().into()).collect(),
            generation: *generation,
        }
    }
}

impl From<status::ToastSnapshot> for ToastSnapshot {
    fn from(snapshot: status::ToastSnapshot) -> Self {
        let status::ToastSnapshot {
            entries,
            generation,
        } = snapshot;
        Self {
            entries: entries
                .into_iter()
                .map(|entry| Arc::new(entry.into()))
                .collect(),
            generation,
        }
    }
}

impl From<&ToastEntry> for status::ToastEntry {
    fn from(entry: &ToastEntry) -> Self {
        let ToastEntry { id, epoch, spec } = entry;
        let ToastSpec {
            level,
            title,
            body,
            timeout,
            dismissible,
            scope,
        } = spec;
        Self {
            id: *id,
            epoch: *epoch,
            spec: status::ToastSpec {
                level: (*level).into(),
                title: title.clone(),
                body: wire_line(body),
                timeout_ms: timeout.map(millis),
                dismissible: *dismissible,
                scope: match scope {
                    ToastScope::Global => status::ToastScope::Global,
                    ToastScope::Session(id) => status::ToastScope::Session(id.clone()),
                },
            },
        }
    }
}

impl From<status::ToastEntry> for ToastEntry {
    fn from(entry: status::ToastEntry) -> Self {
        let status::ToastEntry { id, epoch, spec } = entry;
        let status::ToastSpec {
            level,
            title,
            body,
            timeout_ms,
            dismissible,
            scope,
        } = spec;
        Self {
            id,
            epoch,
            spec: ToastSpec {
                level: level.into(),
                title,
                body: snapshot_line(&body),
                timeout: timeout_ms.map(Duration::from_millis),
                dismissible,
                scope: match scope {
                    status::ToastScope::Global => ToastScope::Global,
                    status::ToastScope::Session(id) => ToastScope::Session(id),
                },
            },
        }
    }
}

impl From<ToastEvent> for status::ToastEvent {
    fn from(event: ToastEvent) -> Self {
        match event {
            ToastEvent::Dismissed => Self::Dismissed,
            ToastEvent::Expired { epoch } => Self::Expired { epoch },
        }
    }
}

impl From<status::ToastEvent> for ToastEvent {
    fn from(event: status::ToastEvent) -> Self {
        match event {
            status::ToastEvent::Dismissed => Self::Dismissed,
            status::ToastEvent::Expired { epoch } => Self::Expired { epoch },
        }
    }
}

impl From<&KeymapSnapshot> for key::KeymapSnapshot {
    /// Leaves out a key the wire cannot name, which no notation binds.
    fn from(snapshot: &KeymapSnapshot) -> Self {
        let KeymapSnapshot {
            entries,
            generation,
        } = snapshot;
        Self {
            entries: entries
                .iter()
                .filter_map(|entry| {
                    let KeymapEntry {
                        key,
                        modifiers,
                        desc,
                        plugin,
                        id,
                        wakes_agent,
                        rhs,
                    } = entry;
                    Some(key::KeymapEntry {
                        id: *id,
                        key: wire_key(KeyEvent::new(*key, *modifiers))?,
                        desc: desc.clone(),
                        plugin: plugin.to_string(),
                        wakes_agent: *wakes_agent,
                        rhs: (*rhs).into(),
                    })
                })
                .collect(),
            generation: *generation,
        }
    }
}

impl From<key::KeymapSnapshot> for KeymapSnapshot {
    fn from(snapshot: key::KeymapSnapshot) -> Self {
        let key::KeymapSnapshot {
            entries,
            generation,
        } = snapshot;
        Self {
            entries: entries
                .into_iter()
                .map(|entry| {
                    let key::KeymapEntry {
                        id,
                        key,
                        desc,
                        plugin,
                        wakes_agent,
                        rhs,
                    } = entry;
                    let pressed = terminal_key(key);
                    KeymapEntry {
                        key: pressed.code,
                        modifiers: pressed.modifiers,
                        desc,
                        plugin: plugin.into(),
                        id,
                        wakes_agent,
                        rhs: rhs.into(),
                    }
                })
                .collect(),
            generation,
        }
    }
}

impl From<KeymapRhs> for key::KeymapRhs {
    fn from(rhs: KeymapRhs) -> Self {
        match rhs {
            KeymapRhs::Callback => Self::Callback,
            KeymapRhs::Action(action) => Self::Action {
                action: action.into(),
            },
            KeymapRhs::Released => Self::Released,
        }
    }
}

impl From<key::KeymapRhs> for KeymapRhs {
    fn from(rhs: key::KeymapRhs) -> Self {
        match rhs {
            key::KeymapRhs::Callback => Self::Callback,
            key::KeymapRhs::Action { action } => Self::Action(action.into()),
            key::KeymapRhs::Released => Self::Released,
        }
    }
}

impl From<&HintSnapshot> for status::HintSnapshot {
    fn from(snapshot: &HintSnapshot) -> Self {
        let HintSnapshot {
            entries,
            generation,
        } = snapshot;
        Self {
            entries: entries
                .iter()
                .map(|(plugin, spans)| status::HintEntry {
                    plugin: plugin.to_string(),
                    spans: spans.clone(),
                })
                .collect(),
            generation: *generation,
        }
    }
}

impl From<status::HintSnapshot> for HintSnapshot {
    fn from(snapshot: status::HintSnapshot) -> Self {
        let status::HintSnapshot {
            entries,
            generation,
        } = snapshot;
        Self {
            entries: entries
                .into_iter()
                .map(|status::HintEntry { plugin, spans }| (plugin.into(), spans))
                .collect(),
            generation,
        }
    }
}
