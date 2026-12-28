//! What a session's client gets of the lines as they are. It follows its messages, the queue, what
//! the agents ask and the conversations by them, with requests of its own over the connection that all sessions
//! of the worker share.

use makima_agent::AgentEvent;
#[cfg(test)]
use makima_agent::journal::JournalMessage;
use makima_protocol::acp::SESSION_REQUEST_PERMISSION;
use makima_protocol::command::CompletionUpdate;
use makima_protocol::event::SessionEventParams;
use makima_protocol::login::LoginNewsParams;
use makima_protocol::method::{
    ANSWERED, ASK_WITHDRAWN, AUTH_REQUIRED, JOURNAL, JOURNAL_SAVED, JOURNAL_START, QUESTION,
    SESSION_ADMITTED, SESSION_CANCELLED, SESSION_CONFIG, SESSION_EVENT, SESSION_INPUT,
    SESSION_STATE, SHELL_NEWS,
};
use makima_protocol::rpc::RequestId;
use makima_protocol::tool::ToolBufUpdate;
#[cfg(test)]
use serde_json::Value;

use super::session_call::CommandEvent;
use super::state_reader::StateNews;

/// Each subscription has the ids up to the next multiple. Those below the first one are of the
/// connection itself.
const IDS_EACH: u64 = 1 << 32;
// TODO: `TOOL_BUF` is missing. Each line wakes the event loop, which paints then, and a call that prints a
// lot would have it paint for each update.
const PASSED: [&str; 15] = [
    JOURNAL_START,
    JOURNAL,
    JOURNAL_SAVED,
    SESSION_EVENT,
    SESSION_CONFIG,
    SESSION_STATE,
    SESSION_REQUEST_PERMISSION,
    QUESTION,
    AUTH_REQUIRED,
    ANSWERED,
    ASK_WITHDRAWN,
    SESSION_ADMITTED,
    SESSION_CANCELLED,
    SESSION_INPUT,
    SHELL_NEWS,
];

/// The replay of a long session stands in the queue at once, and a queue keeps the room that it had. So what is large
/// and rare travels in a box.
pub enum Passed {
    /// Without its end.
    Line(String),
    /// What the line before this one tells of. An [`EventReader`](super::EventReader) reads it.
    Event(Box<SessionEventParams>),
    /// What a running call draws now. The same reader takes it.
    Buffer(Box<ToolBufUpdate>),
    Command(Box<CommandEvent>),
    /// What the root agent did besides. Nobody follows that but tests of the worker.
    #[cfg(test)]
    Root,
    /// What the next line says of the journal, or the answer to who asked for it. Nobody reads it typed but
    /// tests of the worker.
    #[cfg(test)]
    Journal(Box<JournalMessage<Value, Value>>),
    /// What the next line says of the state that a [`StateReader`](super::StateReader) keeps.
    State(Box<StateNews>),
    /// A body that a plugin drew again, for this client alone. See
    /// [`SessionClient::body_sink`](super::SessionClient::body_sink).
    Drawn(Box<AgentEvent>),
    /// Of a login that this client [started](super::SessionCalls::start_login).
    Login(Box<LoginNewsParams>),
    /// For something that this client [completes](super::SessionCalls::complete).
    Completed(Box<CompletionUpdate>),
    /// The replay is complete that the last `JOURNAL_START` began.
    CaughtUp,
    /// Whatever the worker was asked is void.
    Lost,
    /// It is there again, over the connection with this number.
    Back(u64),
    /// The client has everything again that the worker knows. What happened in between was missed.
    Resumed,
}

/// The last id before those of {subscription}.
pub(super) fn ids_after(subscription: u64) -> i64 {
    i64::try_from(subscription.saturating_mul(IDS_EACH)).unwrap_or(i64::MAX)
}

/// The subscription whose client asked this.
pub(super) fn asked_by(id: &RequestId) -> Option<u64> {
    let RequestId::Number(id) = id else {
        return None;
    };
    let subscription = u64::try_from(*id).ok()? / IDS_EACH;
    (subscription > 0).then_some(subscription)
}

pub(super) fn is_passed(method: &str) -> bool {
    PASSED.contains(&method)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Of the queue, for each line.
    const MOST_BYTES: usize = 32;
    /// Of a record, besides what the record holds itself.
    const MOST_BYTES_OF_STATE: usize = 96;

    #[test]
    fn a_line_that_waits_takes_little_room() {
        assert!(size_of::<Passed>() <= MOST_BYTES);
        let state = size_of::<StateNews>();
        assert!(state <= MOST_BYTES_OF_STATE, "{state}");
    }
}
