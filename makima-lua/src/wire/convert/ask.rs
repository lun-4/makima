//! Asks and their answers to their wire form and back.

use makima_agent::permissions::PermissionAnswer;
use makima_agent::session::AnswerKey;
use makima_protocol::acp::{
    PermissionOptionKind as OptionKind, PermissionOutcome, PermissionResult, PermissionResultMeta,
};
use makima_protocol::ask::{self, PermissionAnswer as WireAnswer};

/// What a client that knows only ACP can pick. The rejection lasts as long as
/// the folder's trust allows, so its name makes no promise.
pub(in crate::wire) const OPTIONS: [(OptionKind, &str); 4] = [
    (OptionKind::AllowOnce, "Allow once"),
    (
        OptionKind::AllowAlways,
        "Allow for the rest of this session",
    ),
    (OptionKind::RejectOnce, "Reject once"),
    (OptionKind::RejectAlways, "Reject from now on"),
];

pub(in crate::wire) fn wire_key(key: &AnswerKey) -> ask::AnswerKey {
    ask::AnswerKey {
        agent_id: key.agent_id(),
        ask_id: key.ask_id(),
    }
}

pub(in crate::wire) fn agent_key(key: ask::AnswerKey) -> AnswerKey {
    let ask::AnswerKey { agent_id, ask_id } = key;
    AnswerKey::from_parts(agent_id, ask_id)
}

pub(in crate::wire) fn permission_result(answer: PermissionAnswer) -> PermissionResult {
    let (option_id, answer) = match answer {
        PermissionAnswer::AllowOnce => (OptionKind::AllowOnce, WireAnswer::AllowOnce),
        PermissionAnswer::AllowSession => (OptionKind::AllowAlways, WireAnswer::AllowSession),
        PermissionAnswer::AllowAlwaysProject => {
            (OptionKind::AllowAlways, WireAnswer::AllowAlwaysProject)
        }
        PermissionAnswer::AllowAlwaysLocal => {
            (OptionKind::AllowAlways, WireAnswer::AllowAlwaysLocal)
        }
        PermissionAnswer::AllowAlwaysGlobal => {
            (OptionKind::AllowAlways, WireAnswer::AllowAlwaysGlobal)
        }
        PermissionAnswer::Deny => (OptionKind::RejectOnce, WireAnswer::Deny),
        PermissionAnswer::DenyWithGuidance(guidance) => (
            OptionKind::RejectOnce,
            WireAnswer::DenyWithGuidance { guidance },
        ),
        PermissionAnswer::DenyAlwaysProject => {
            (OptionKind::RejectAlways, WireAnswer::DenyAlwaysProject)
        }
        PermissionAnswer::DenyAlwaysLocal => {
            (OptionKind::RejectAlways, WireAnswer::DenyAlwaysLocal)
        }
        PermissionAnswer::DenyAlwaysGlobal => {
            (OptionKind::RejectAlways, WireAnswer::DenyAlwaysGlobal)
        }
    };
    PermissionResult {
        outcome: PermissionOutcome::Selected { option_id },
        meta: PermissionResultMeta {
            answer: Some(answer),
        },
    }
}

pub(in crate::wire) fn permission_answer(result: PermissionResult) -> PermissionAnswer {
    let PermissionResult {
        outcome,
        meta: PermissionResultMeta { answer },
    } = result;
    match answer {
        Some(WireAnswer::AllowOnce) => PermissionAnswer::AllowOnce,
        Some(WireAnswer::AllowSession) => PermissionAnswer::AllowSession,
        Some(WireAnswer::AllowAlwaysProject) => PermissionAnswer::AllowAlwaysProject,
        Some(WireAnswer::AllowAlwaysLocal) => PermissionAnswer::AllowAlwaysLocal,
        Some(WireAnswer::AllowAlwaysGlobal) => PermissionAnswer::AllowAlwaysGlobal,
        Some(WireAnswer::Deny) => PermissionAnswer::Deny,
        Some(WireAnswer::DenyWithGuidance { guidance }) => {
            PermissionAnswer::DenyWithGuidance(guidance)
        }
        Some(WireAnswer::DenyAlwaysProject) => PermissionAnswer::DenyAlwaysProject,
        Some(WireAnswer::DenyAlwaysLocal) => PermissionAnswer::DenyAlwaysLocal,
        Some(WireAnswer::DenyAlwaysGlobal) => PermissionAnswer::DenyAlwaysGlobal,
        None => match outcome {
            PermissionOutcome::Cancelled => PermissionAnswer::Deny,
            PermissionOutcome::Selected { option_id } => match option_id {
                OptionKind::AllowOnce => PermissionAnswer::AllowOnce,
                OptionKind::AllowAlways => PermissionAnswer::AllowSession,
                OptionKind::RejectOnce => PermissionAnswer::Deny,
                OptionKind::RejectAlways => PermissionAnswer::DenyAlwaysProject,
            },
        },
    }
}
