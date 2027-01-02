//! What the frontend tells the host, and what it asks.

use std::sync::Arc;

use makima_agent::BufferSnapshot;
use makima_config::{ClockFormat, ToolOutputLines};
use makima_domain::ModelSelection;
use makima_highlight::HighlightTheme;
use makima_protocol::tool::{Appearance, ToolBody, ToolClick, ToolClickTarget};
use makima_protocol::{buffer, frontend, reference, ui};
use makima_providers::ModelReport;
use serde_json::{from_value, to_value};

use super::line::{snapshot_line, wire_lines};
use crate::runtime::RestoreReply;
use crate::tool_calls::ToolBodyRequest;
use crate::wire::ToolClickRequest;
use crate::{
    CompletionCtx, HostNotice, ItemSpec, MessageLabel, MessageLabelAgent, MessageLabelContext,
    PickerEvent,
};

pub(in crate::wire) fn wire_clock_format(format: ClockFormat) -> frontend::ClockFormat {
    match format {
        ClockFormat::Hour12 => frontend::ClockFormat::Hour12,
        ClockFormat::Hour24 => frontend::ClockFormat::Hour24,
        ClockFormat::System => frontend::ClockFormat::System,
    }
}

pub(in crate::wire) fn clock_format(format: frontend::ClockFormat) -> ClockFormat {
    match format {
        frontend::ClockFormat::Hour12 => ClockFormat::Hour12,
        frontend::ClockFormat::Hour24 => ClockFormat::Hour24,
        frontend::ClockFormat::System => ClockFormat::System,
    }
}

mirror_struct!(MessageLabelAgent, frontend::LabelAgent { id, name, parent; into; maybe});
mirror_struct!(ItemSpec, reference::ReferenceItem { label, kind, insertion, description; into; maybe});
mirror_struct!(CompletionCtx, reference::ReferenceListParams { mode, models, surface; into; maybe});

impl From<PickerEvent> for ui::PickerEvent {
    fn from(event: PickerEvent) -> Self {
        match event {
            PickerEvent::Change { index } => Self::Change { index },
            PickerEvent::Timeout => Self::Timeout,
            PickerEvent::Done => Self::Done,
        }
    }
}

impl From<ui::PickerEvent> for PickerEvent {
    fn from(event: ui::PickerEvent) -> Self {
        match event {
            ui::PickerEvent::Change { index } => Self::Change { index },
            ui::PickerEvent::Timeout => Self::Timeout,
            ui::PickerEvent::Done => Self::Done,
        }
    }
}

pub(in crate::wire) fn wire_notice(
    session_id: String,
    notice: HostNotice,
) -> frontend::ClientNotice {
    let HostNotice {
        text,
        level,
        key,
        agent_id,
        turn_id,
        timeout_ms,
    } = notice;
    frontend::ClientNotice {
        session_id,
        text,
        level: level.into(),
        key,
        agent_id,
        turn_id,
        timeout_ms,
    }
}

pub(in crate::wire) fn host_notice(notice: frontend::ClientNotice) -> (String, HostNotice) {
    let frontend::ClientNotice {
        session_id,
        text,
        level,
        key,
        agent_id,
        turn_id,
        timeout_ms,
    } = notice;
    (
        session_id,
        HostNotice {
            text,
            level: level.into(),
            key,
            agent_id,
            turn_id,
            timeout_ms,
        },
    )
}

/// Row 0 is a click outside the body.
fn click_target(row: usize) -> ToolClickTarget {
    match row {
        0 => ToolClickTarget::Header,
        line => ToolClickTarget::Body(line),
    }
}

fn click_row(target: ToolClickTarget) -> usize {
    match target {
        ToolClickTarget::Header => 0,
        ToolClickTarget::Body(line) => line,
    }
}

pub(in crate::wire) fn click_targets(rows: Vec<usize>) -> Vec<ToolClickTarget> {
    rows.into_iter().map(click_target).collect()
}

pub(in crate::wire) fn click_rows(targets: Vec<ToolClickTarget>) -> Vec<usize> {
    targets.into_iter().map(click_row).collect()
}

pub(in crate::wire) fn wire_click(click: ToolClickRequest) -> ToolClick {
    let ToolClickRequest {
        row,
        body:
            ToolBodyRequest {
                id,
                agent,
                clicks,
                theme,
                header_only: _,
            },
        detached,
    } = click;
    ToolClick {
        id,
        target: click_target(row),
        agent,
        clicks: click_targets(clicks),
        detached,
        theme,
    }
}

pub(in crate::wire) fn clicked(click: ToolClick) -> ToolClickRequest {
    let ToolClick {
        id,
        target,
        agent,
        clicks,
        detached,
        theme,
    } = click;
    ToolClickRequest {
        row: click_row(target),
        body: ToolBodyRequest {
            id,
            agent,
            clicks: click_rows(clicks),
            theme,
            header_only: false,
        },
        detached,
    }
}

fn wire_buffer(snapshot: &BufferSnapshot) -> buffer::BufferSnapshot {
    buffer::BufferSnapshot {
        version: 0,
        lines: wire_lines(&[], &snapshot.lines),
    }
}

fn buffer_snapshot(snapshot: &buffer::BufferSnapshot) -> BufferSnapshot {
    let lines = snapshot.lines.iter().map(|line| snapshot_line(line));
    BufferSnapshot::from_arc(Arc::new(lines.collect()))
}

impl From<RestoreReply> for ToolBody {
    fn from(reply: RestoreReply) -> Self {
        let RestoreReply {
            body,
            header,
            agent,
        } = reply;
        Self {
            body: body.as_ref().map(wire_buffer),
            header: header.as_ref().map(wire_buffer),
            agent,
        }
    }
}

impl From<ToolBody> for RestoreReply {
    fn from(body: ToolBody) -> Self {
        let ToolBody {
            body,
            header,
            agent,
        } = body;
        Self {
            body: body.as_ref().map(buffer_snapshot),
            header: header.as_ref().map(buffer_snapshot),
            agent,
        }
    }
}

pub(in crate::wire) fn wire_appearance(
    theme: &HighlightTheme,
    output_lines: ToolOutputLines,
) -> serde_json::Result<Appearance> {
    Ok(Appearance {
        syntax: to_value(theme.syntax())?,
        colors: theme
            .colors()
            .iter()
            .map(|(name, color)| (name.clone(), *color))
            .collect(),
        output_lines: from_value(to_value(output_lines)?)?,
    })
}

pub(in crate::wire) fn appearance(
    appearance: Appearance,
) -> serde_json::Result<(HighlightTheme, ToolOutputLines)> {
    let Appearance {
        syntax,
        colors,
        output_lines,
    } = appearance;
    Ok((
        HighlightTheme::new(from_value(syntax)?, colors),
        from_value(to_value(output_lines)?)?,
    ))
}

/// Carries the plain selection: the host resolves it itself.
pub(in crate::wire) fn wire_label(
    label: MessageLabel,
    ctx: MessageLabelContext,
) -> frontend::LabelParams {
    let MessageLabelContext {
        agent,
        model,
        mode,
        generation,
    } = ctx;
    frontend::LabelParams {
        label: label.into(),
        agent: agent.into(),
        model: match model {
            ModelReport::Resolved(selection) => {
                let ModelSelection { model, settings } = *selection;
                ModelSelection::new(model.id, settings)
            }
            ModelReport::Unresolved(selection) => selection,
        },
        mode,
        generation,
    }
}

pub(in crate::wire) fn label_request(
    params: frontend::LabelParams,
) -> (MessageLabel, MessageLabelContext) {
    let frontend::LabelParams {
        label,
        agent,
        model,
        mode,
        generation,
    } = params;
    (
        label.into(),
        MessageLabelContext {
            agent: agent.into(),
            model: ModelReport::Unresolved(model),
            mode,
            generation,
        },
    )
}
