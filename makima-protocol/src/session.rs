//! Sessions as a whole: how one stands, and the management a plugin asks the
//! client for.

use makima_domain::ModelId;
use makima_domain::id::{AgentId, MakimaId};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Sent after a subscription, then whenever it changed, before the event or
/// answer that goes with the change.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionState {
    pub session_id: String,
    /// Nothing asks for permission.
    pub yolo: bool,
    /// Why the session was not saved the last time, until it is saved again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub save_error: Option<String>,
    /// Set once the worker stopped the session for good. Nothing of it is
    /// saved from then on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended: Option<SessionEnd>,
}

/// Why a session stopped that no client closed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum SessionEnd {
    /// Another process took its lease.
    LockLost,
    /// It was deleted by another process.
    Deleted,
}

/// Which session to open.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum OpenSession {
    New {
        /// Absent takes the saved default model, or without one that of the
        /// session in [`OpenParams::beside`].
        #[serde(default, skip_serializing_if = "Option::is_none")]
        model: Option<ModelId>,
        /// What the session is to be called, for a client that has talked about
        /// it before it was there. One of that name is opened again as long as
        /// nothing was said in it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        id: Option<MakimaId>,
    },
    Stored {
        id: MakimaId,
    },
    /// The last session, as [`Self::Stored`], or a new one when its log cannot
    /// be read.
    Latest {
        id: MakimaId,
    },
    /// One that a client had open before it was worth saving. It goes on from
    /// `records`, unless the store has it by now.
    Unsaved {
        id: MakimaId,
        /// Its whole journal, one JSON text each.
        records: Vec<String>,
    },
    /// The session of an [`Approved::Linked`](crate::plan::Approved) plan.
    Linked {
        id: MakimaId,
    },
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OpenReason {
    #[default]
    Tab,
    /// The first session of a client. It opens before its provider is ready,
    /// and prompts wait for that.
    Startup,
    /// Like `Startup`, for a session the client had before. It may belong to
    /// another directory. Its last worker may have been killed, so this waits
    /// until its lease is stale.
    Reload,
    /// Starts over from the session it replaces, with its permissions.
    Reset,
    /// Goes back to the session that planned the one it replaces.
    Planning,
    /// Like `Reload`, for a session whose worker died. That could not release
    /// it, so this waits until its lease is stale.
    Restart,
    /// Like `Restart`, for a session that its user stopped: turns that were cut
    /// off are over, and what waited for them goes in with the next message.
    Stopped,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpenParams {
    pub session: OpenSession,
    #[serde(default)]
    pub reason: OpenReason,
    /// The session whose place the new one takes. It goes on until the client
    /// closes it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub in_place_of: Option<MakimaId>,
    /// The session the user looks at.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub beside: Option<MakimaId>,
    /// The lease that an earlier worker of the same daemon had on a stored
    /// session. It is taken over at once, though it looks alive.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous: Option<SessionLease>,
}

/// The right to write a session, as the store knows it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionLease {
    pub token: String,
    pub pid: u32,
}

/// The session is open, but no agent of it runs before
/// [`SESSION_ACTIVATE`](crate::method::SESSION_ACTIVATE).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpenedSession {
    pub session_id: MakimaId,
    pub root: AgentId,
    /// It has something to show.
    pub resumed: bool,
    /// The file of the plan it works on does not exist.
    #[serde(default)]
    pub plan_missing: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
    /// For a session that was open before, it can be missing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease: Option<SessionLease>,
}

/// The store is out of reach; the message says what could not be done.
pub const STORE_DISCONNECTED_CODE: i64 = -32012;

/// What becomes of a session that its client closes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CloseReason {
    /// Another session took its place.
    Replaced,
    /// Another session that started over from it took its place.
    Reset,
    /// Its work goes on in another session.
    Parked,
    /// It was opened for nothing. It is deleted unless it holds something.
    Unused,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CloseParams {
    pub session_id: MakimaId,
    pub reason: CloseReason,
}

/// The client is done with the session.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Closed {
    /// It goes on, because a daemon runs the worker.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub kept: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GiveParams {
    pub session_id: MakimaId,
    /// Ends what runs in the background first. Its agent hears so, and may go
    /// on with a turn.
    #[serde(default)]
    pub stops_jobs: bool,
    /// Without it, the answer only says what runs.
    pub now: bool,
}

/// What came of a [`GiveParams`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Given {
    /// The session is saved, closed and released.
    pub is_given: bool,
    /// What still runs otherwise, for the user.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub waiting_for: Vec<String>,
    /// How many of those run in the background, where they can be stopped.
    #[serde(default)]
    pub jobs: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeleteParams {
    pub session_id: MakimaId,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListParams {
    /// Of every directory, not only the worker's.
    pub all: bool,
}

/// A stored session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionRow {
    pub id: MakimaId,
    pub title: String,
    pub updated_at: u64,
    pub cwd: String,
    pub message_count: usize,
    pub open_elsewhere: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetitleParams {
    pub session_id: MakimaId,
    pub title: String,
}

/// Sent when everything is saved, or the worker gave up on it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShutdownResult {
    /// One line for the user per session with records that were not saved.
    pub unsaved: Vec<String>,
    /// Sessions that another process deleted while they were open here.
    pub deleted: Vec<MakimaId>,
    /// Nothing ended, because a daemon runs the worker.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub kept: bool,
}

/// How the worker reaches its store.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageState {
    /// Unix time in milliseconds; absent while connected.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disconnected_since_ms: Option<u64>,
    /// Why the store turns the worker away.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refusal: Option<String>,
}

/// Work that an earlier process left unfinished.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Interrupted {
    /// Turns that go on.
    pub turns: usize,
    /// Background calls that are lost.
    pub calls: usize,
}

/// While a client holds the session, no tool hears from its stream that the
/// root is idle, so none goes on by itself.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HoldParams {
    pub session_id: String,
    pub held: bool,
}

/// The client understood a [`SessionRequest`] and said no; the error message
/// is for the plugin.
pub const SESSION_REFUSED_CODE: i64 = -32011;
/// Another process holds the lease of the session. Every other refusal says nothing about whose it
/// is.
pub const SESSION_BUSY_CODE: i64 = -32016;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum SessionRequest {
    List,
    ListAll,
    Live,
    Read {
        id: MakimaId,
    },
    /// The newest `last` messages of a live session, all without `last`.
    Messages {
        id: MakimaId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        last: Option<usize>,
    },
    New {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        prompt: Option<String>,
        focus: bool,
    },
    Focus {
        id: String,
    },
    Delete {
        id: String,
    },
    SetTitle {
        id: String,
        title: String,
    },
    /// Hands the session that the user looks at to the daemon of this machine,
    /// or calls that off.
    HandOver {
        /// Ends what runs in the background instead of waiting for it.
        stops_jobs: bool,
    },
    Notify(SessionNotify),
}

/// What a plugin reports to the main agent of a session, which may be open in
/// another worker.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionNotify {
    pub id: MakimaId,
    pub text: String,
    /// Starts a turn once the session is idle.
    pub wake: bool,
}

/// The JSON Lua gets back. A refusal is an error response with
/// [`SESSION_REFUSED_CODE`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SessionReply(pub Value);
