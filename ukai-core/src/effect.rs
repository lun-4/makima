use serde::{Deserialize, Serialize};

use makima_client::{QuestionId, Raw, Time};

use crate::{
    values::{Key, LinkId, SaveId, StreamId},
    view::View,
};

/// Where a stream goes.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Via {
    /// To the daemon that sent this page.
    Daemon,
    Link(LinkId),
}

/// Why a question got no answer, as a sentence for the user.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Failed {
    pub text: String,
    /// What was asked may have been done all the same: it went out to the daemon, and nothing said
    /// that it was not done. A broken link after that leaves it open.
    pub may_be_done: bool,
}

impl Failed {
    /// Nothing of what was asked was done.
    pub fn undone(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            may_be_done: false,
        }
    }
}

/// Something for the shell to do. Those of one input come in this order: what is for the
/// network, with answers and logs between, as it was decided; then what is to be saved; then at most
/// one [`Self::Show`]; and last at most one [`Self::WakeAt`].
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Effect {
    /// Be on the network with this key, in place of any other. Told with
    /// [`Input::Joined`](crate::Input::Joined). If it fails, every [`Self::Dial`] fails with the
    /// reason, and each tries it again first.
    Join {
        key: Key,
        /// The relay to use. Without one, nodes are reached only on their networks.
        relay: Option<String>,
        /// Nodes may be behind other relays, and a public service knows which.
        looks_up: bool,
    },
    /// Every link ends, and the key is dropped.
    Leave,
    /// Reach a node. `places` are where it may be: a url of a relay, or an ip, a colon and a port.
    /// Told with [`Input::LinkUp`](crate::Input::LinkUp) or
    /// [`Input::LinkLost`](crate::Input::LinkLost). The shell has no time limit of its own.
    Dial {
        link: LinkId,
        node: String,
        places: Vec<String>,
    },
    /// End a link, or a try to get one, at once and without sending the rest. Nothing is told.
    HangUp { link: LinkId },
    /// Open a stream. It is written to right away, and the shell keeps that until it is open. The
    /// first one of a link is where nodes greet each other. A stream that cannot be opened is
    /// [`Input::Closed`](crate::Input::Closed).
    Open { stream: StreamId, via: Via },
    /// Never more than [`WRITE_BYTES`](Self::WRITE_BYTES). The bytes are not in the JSON:
    /// `ukai-core.wasm` puts them behind it.
    Write {
        stream: StreamId,
        #[serde(skip)]
        bytes: Vec<u8>,
    },
    /// End a stream once all of it was sent. Nothing is told.
    Close { stream: StreamId },
    /// Keep `text` in the slot in place of what was there, or nothing. It holds secrets. Told with
    /// [`Input::Saved`](crate::Input::Saved) once it would outlive the app.
    Save {
        save: SaveId,
        slot: String,
        text: Option<String>,
    },
    /// Exactly one for each question, unless the core ends. A failure is a sentence for the user.
    Answer {
        question: QuestionId,
        answer: Result<Raw, Failed>,
    },
    /// Never empty. Not again before [`Input::Drawn`](crate::Input::Drawn).
    Show(Vec<View>),
    /// Give an [`Input::Tick`](crate::Input::Tick) then, in place of any time before. `None` when
    /// nothing is due. Told when it changes, and after a tick that came
    /// too early.
    WakeAt(Option<Time>),
    /// For whoever looks for a mistake. It holds no secrets.
    Log(String),
}

impl Effect {
    /// The daemon takes no longer messages on a WebSocket.
    pub const WRITE_BYTES: usize = 256 << 10;
}
