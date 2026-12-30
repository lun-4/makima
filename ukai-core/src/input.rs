use std::collections::BTreeMap;

use makima_domain::id::RANDOM_BYTES;
use serde::{Deserialize, Serialize};

use makima_client::{self as client, Raw};

use crate::{
    action::Action,
    values::{LinkId, SaveId, StreamId},
};

/// Of [`Start::seed`].
pub const SEED_BYTES: usize = RANDOM_BYTES;

/// What a [`Core`](crate::Core) begins with. The same again makes the same core, also after the
/// shell was killed.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Start {
    /// Every slot that was [saved](crate::Effect::Save), by its name.
    pub stored: BTreeMap<String, String>,
    /// What the app was opened with, such as the part of an address behind its `#`. It may have a
    /// ticket or a login code in it.
    pub text: String,
    /// A daemon sent this page, and takes streams without a link.
    pub is_served: bool,
    /// Fresh random bytes from the system. With the time they become the ids of what is started
    /// here.
    pub seed: [u8; SEED_BYTES],
    pub screen: Screen,
}

/// What there is to show things on.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Screen {
    /// What other devices call this one until the user says something else.
    pub name: String,
    /// It can reach other nodes through a relay only, as browsers do.
    pub needs_relay: bool,
    /// It draws styled lines and what plugins show. Otherwise the core refuses those for it.
    pub is_rich: bool,
    /// It draws a [`Milestone`](crate::view::Milestone), and what was
    /// [spent](crate::view::Spent) on a call. Needs the feature `milestones`.
    #[serde(default)]
    pub has_milestones: bool,
    /// How tool output is drawn, in the shape of `makima_protocol::tool::Appearance`.
    pub appearance: Raw,
    /// The names of its themes, if the user can choose one.
    #[serde(default)]
    pub themes: Vec<String>,
    /// What it can do besides, by the names in `makima-client/src/surfaces.rs`. What is not in
    /// here is refused for it.
    #[serde(default)]
    pub own_menus: Vec<String>,
}

impl Screen {
    /// What a session has to know of it.
    pub(crate) fn of_session(&self) -> client::Screen {
        client::Screen {
            word: client::Word::Thread,
            is_rich: self.is_rich,
            has_milestones: self.has_milestones,
            appearance: self.appearance.clone(),
            themes: self.themes.clone(),
            own_menus: self.own_menus.clone(),
        }
    }
}

/// Something that happened outside. Each comes with the [`Time`](crate::Time) it happened at.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Input {
    /// The app is there for the user, maybe again or on another network: whatever looks alive may
    /// not be. Nothing is connected before the first one.
    Awake,
    /// What lets this client in, if it is on the machine of the daemon and may read that. It is not
    /// stored. Whatever waits for the daemon is tried at once.
    Token(String),
    /// The app went to the background, and lets go of the network until it is [`Self::Awake`]. What
    /// is being sent goes out first, but gets no more than half a minute.
    Asleep,
    /// This device is on the network, as this node.
    Joined { node: String },
    /// The other node was reached, and holds the key that its id stands for.
    LinkUp { link: LinkId },
    /// Whether bytes go straight to the other node, and not through a relay.
    LinkPath { link: LinkId, is_direct: bool },
    /// It was never up, or is gone. Without a `reason` the other end just does not answer.
    LinkLost {
        link: LinkId,
        reason: Option<String>,
    },
    /// Any part of what the other end wrote. It may end within a line or a letter.
    Received { stream: StreamId, bytes: Vec<u8> },
    /// Nothing more comes, and nothing more arrives there. It needs no answer.
    Closed {
        stream: StreamId,
        reason: Option<String>,
    },
    /// What came of an [`Effect::Save`](crate::Effect::Save).
    Saved {
        save: SaveId,
        problem: Option<String>,
    },
    /// Another core of this device wrote the slot, such as the same page in another tab, or may have
    /// done so while this one was away. Without a `text` it is empty now. The drafts of both are
    /// kept, and a device that was forgotten there is forgotten here.
    Stored { slot: String, text: Option<String> },
    /// The screen has all of the last [`Effect::Show`](crate::Effect::Show), and time for more.
    /// Best about once for each frame.
    Drawn,
    /// It is as late as [`Effect::WakeAt`](crate::Effect::WakeAt) said. Too early or too often is
    /// no harm.
    Tick,
    /// The user did something.
    Act(Action),
}
