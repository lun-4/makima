//! Continues an idle root for a plugin's tool, without asking a frontend.

use std::sync::Arc;

use makima_agent::actor::{ToolIdleFence, TurnAdmissionOptions};
use makima_agent::{
    AgentInput, AgentRef, SessionMailbox, SubmitWhen, TurnId, TurnOrigin, TurnProvenance,
};

/// Drops the wake when anything else has a claim on the root: a turn since
/// {after}, held input, a child's delivery, or a `makima.session.notify` that
/// wakes it. The tool hears of the next idle after that and can ask again.
pub fn admit_tool_wake(
    root: &AgentRef,
    message: String,
    fence: ToolIdleFence,
    after: TurnId,
    plugin: &Arc<str>,
    generation: u64,
) {
    let manager = root.manager();
    // Retired once the session closes or loses its lease.
    let Some(session) = manager.plugin_session() else {
        return;
    };
    if root.input_held() || SessionMailbox::open(session.id()).is_ok_and(|mailbox| mailbox.wakes())
    {
        return;
    }
    let Ok(actor) = manager.actor(root.id()) else {
        return;
    };
    let admitted = actor.submit(
        AgentInput {
            message,
            images: Vec::new(),
            preamble: Vec::new(),
            prompt: None,
            resend: None,
        },
        None,
        String::new(),
        TurnAdmissionOptions {
            when: SubmitWhen::After {
                turn: after,
                tool_fence: Some(fence),
            },
            provenance: TurnProvenance {
                origin: TurnOrigin::Plugin,
                plugin: Some(plugin.to_string()),
                plugin_generation: Some(generation),
                ..Default::default()
            },
            ..Default::default()
        },
    );
    if let Err(error) = admitted {
        tracing::debug!(%error, %plugin, root = %root.id(), "tool wake was not admitted");
    }
}
