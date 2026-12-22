//! What the frontend tells the host, and what it asks.

use makima_config::ClockFormat;
use makima_domain::ModelSelection;
use makima_protocol::tool::ToolClickTarget;
use makima_protocol::{frontend, reference, ui};
use makima_providers::ModelReport;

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

mirror_struct!(MessageLabelAgent, frontend::LabelAgent { id, name, parent; into });
mirror_struct!(ItemSpec, reference::ReferenceItem { label, kind, insertion, description; into });
mirror_struct!(CompletionCtx, reference::ReferenceListParams { mode, models; into });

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
        timeout_ms,
    } = notice;
    frontend::ClientNotice {
        session_id,
        text,
        level: level.into(),
        key,
        agent_id,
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
        timeout_ms,
    } = notice;
    (
        session_id,
        HostNotice {
            text,
            level: level.into(),
            key,
            agent_id,
            timeout_ms,
        },
    )
}

/// Row 0 is a click outside the body.
pub(in crate::wire) fn click_target(row: usize) -> ToolClickTarget {
    match row {
        0 => ToolClickTarget::Header,
        line => ToolClickTarget::Body(line),
    }
}

pub(in crate::wire) fn click_row(target: ToolClickTarget) -> usize {
    match target {
        ToolClickTarget::Header => 0,
        ToolClickTarget::Body(line) => line,
    }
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
            ModelReport::Resolved(ModelSelection { model, settings }) => {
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
