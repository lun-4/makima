//! Sessions that something else on this machine runs. makima does not know what that is: the binary
//! passes in who does, and without anybody every session opens here.

use std::collections::HashSet;
use std::convert::Infallible;
use std::path::PathBuf;
use std::sync::Arc;

use makima_domain::id::MakimaId;

use crate::Passage;

/// Whoever runs sessions beside this process. Every method may block, also on the network.
pub trait SessionsElsewhere: Send + Sync {
    /// The way to {session}. `None` when it is not there, so that it can be opened here: whether that
    /// works is up to its lease. The error is for the user.
    fn attach(&self, session: MakimaId) -> Result<Option<SessionElsewhere>, String>;

    /// The sessions that are open there now.
    fn running(&self) -> HashSet<String>;

    /// Tells the user why {session} cannot be opened here, if it is there.
    fn busy(&self, session: MakimaId) -> Option<String>;

    /// Whoever takes sessions over, if anybody does.
    fn taker(&self) -> Option<&dyn TakesSessions> {
        None
    }
}

/// The way to a session that runs elsewhere.
pub struct SessionElsewhere {
    pub passage: Arc<dyn Passage>,
    /// Closes once nobody runs it there any more.
    pub gone: flume::Receiver<Infallible>,
    /// Where it began.
    pub cwd: PathBuf,
}

/// Opens sessions that were closed somewhere else, and goes on with them. Every method but
/// [`Self::ends_after`] blocks.
pub trait TakesSessions {
    /// Whether it would take {session}. Nothing closes before it said so. The error is for the user.
    fn would_take(&self, session: MakimaId) -> Result<(), String>;

    /// Opens {session}, which is saved and which nobody has open any more.
    fn take(&self, session: MakimaId, cwd: String) -> Taken;

    /// What of the session does not last there, for the user.
    fn ends_after(&self) -> Option<String>;
}

/// What became of a session that somebody was to take.
#[derive(Debug)]
pub enum Taken {
    Taken,
    /// It is not there, for sure.
    Refused(String),
    /// It may be there.
    Unknown(String),
}
