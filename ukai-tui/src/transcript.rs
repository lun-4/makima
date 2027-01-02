//! What was said in a thread, from its records alone. Nothing runs for it.

use std::sync::Arc;

use makima_agent::journal::{
    Head, JournalMessage, JournalReplica, ReplicaError, SessionJournalSnapshot,
};
use makima_providers::{ContentBlock, Message, Role};
use serde_json::Value;

/// One thing that was said or done, in order.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Said {
    User(String),
    Agent(String),
    /// A tool ran with this input, as JSON.
    Tool {
        name: String,
        input: String,
    },
    Output {
        text: String,
        is_error: bool,
    },
}

/// A session as its records tell it.
fn projection(records: &[(u64, String)]) -> Result<Arc<SessionJournalSnapshot>, ReplicaError> {
    let mut replica = JournalReplica::default();
    replica.receive(JournalMessage::Start { after_ord: None })?;
    for (ord, record) in records {
        let record: Value = serde_json::from_str(record)?;
        let ord = Some(*ord);
        replica.receive(JournalMessage::Stored { ord, record })?;
    }
    replica.receive(JournalMessage::CaughtUp(Head {
        log_version: None,
        next_ord: None,
    }))?;
    replica.projection()
}

/// The conversation of the main agent, as far as it is not compacted away.
pub fn transcript(records: &[(u64, String)]) -> Result<Vec<Said>, ReplicaError> {
    let projection = projection(records)?;
    let messages = projection.root_history().map(|history| &history.messages);
    Ok(messages
        .into_iter()
        .flat_map(|messages| messages.iter())
        .filter(|message| !message.is_observation() && !message.is_system_note())
        .flat_map(said)
        .collect())
}

fn said(message: &Message) -> Vec<Said> {
    let of_user = message.role == Role::User;
    let typed = of_user.then(|| message.user_text()).flatten();
    let typed = typed.map(|text| Said::User(text.to_owned()));
    let rest = message.content.iter().filter_map(|block| match block {
        ContentBlock::Text { text } if !of_user && !text.trim().is_empty() => {
            Some(Said::Agent(text.clone()))
        }
        ContentBlock::ToolUse { name, input, .. } => Some(Said::Tool {
            name: name.clone(),
            input: input.to_string(),
        }),
        ContentBlock::ToolResult {
            content, is_error, ..
        } => Some(Said::Output {
            text: content.clone(),
            is_error: *is_error,
        }),
        _ => None,
    });
    typed.into_iter().chain(rest).collect()
}
