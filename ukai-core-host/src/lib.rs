//! Runs `ukai-core` for the clients that are written in Rust. A mistake in it ends the core and not
//! the client, which begins again from what was saved, as the page does after a trap.
//! `ukai-core/src/lib.rs` says what a client has to keep to.
//!
//! The types of the core are here as well, so that a client depends on this crate and never on
//! `ukai-core`: a core that it ran itself would take the client along when it panics.

use std::{
    cell::{Cell, RefCell},
    mem,
    panic::{self, AssertUnwindSafe},
    sync::Once,
};

use thiserror::Error;
pub use ukai_core::{
    Action, ComposeAction, DialogAction, Effect, Failed, Input, Key, LinkId, NewThreadAction,
    PermissionChoice, QuestionId, Raw, RevokeAction, SEED_BYTES, SaveId, Screen, SessionAction,
    SourceAnswer, Start, StreamId, Time, Via, View, Written, view,
};
use ukai_core::{Clock, Core, Ticket};

const NO_REASON: &str = "it gave no reason";
const ENDED_BEFORE: &str = "it had ended before";

static HOOK: Once = Once::new();

thread_local! {
    static RUNS_CORE: Cell<bool> = const { Cell::new(false) };
    static LAST_PANIC: RefCell<Option<String>> = const { RefCell::new(None) };
}

/// Only a new [`Host`] helps, from what was saved.
#[derive(Clone, Debug, Error)]
#[error("the core of ukai ended: {0}")]
pub struct Ended(pub String);

/// For [`Start::seed`].
///
/// # Panics
///
/// If the system has no random bytes.
#[must_use]
pub fn fresh_seed() -> [u8; SEED_BYTES] {
    let mut seed = [0; SEED_BYTES];
    getrandom::fill(&mut seed).expect("the system has random bytes");
    seed
}

/// Why `text` lets this device in nowhere, for the user, or `None` if it has a ticket in it. For a
/// camera or a field, before anything is enrolled.
#[must_use]
pub fn ticket_problem(text: &str, needs_relay: bool) -> Option<String> {
    let found = Ticket::find(text, needs_relay);
    found.err().map(|problem| problem.to_string())
}

/// A running core.
pub struct Host {
    /// Gone once it ended.
    core: Option<Core>,
    clock: Clock,
}

impl Host {
    /// # Errors
    /// When the core ended over what was saved.
    pub fn new(start: &Start) -> Result<Self, Ended> {
        Ok(Self {
            core: Some(guarded(|| Core::new(start))?),
            clock: Clock::default(),
        })
    }

    /// The time for [`Self::handle`]. `wall_ms` is since 1970 and may jump. `steady_ms` is since
    /// anything, and may stand still while the device sleeps.
    pub fn now(&mut self, wall_ms: u64, steady_ms: u64) -> Time {
        self.clock.now(wall_ms, steady_ms)
    }

    /// What there is to do after `input`, in this order.
    ///
    /// # Errors
    /// When the core ended.
    pub fn handle(&mut self, now: Time, input: Input) -> Result<Vec<Effect>, Ended> {
        self.run(|core| core.handle(now, input))
    }

    fn run<T>(&mut self, act: impl FnOnce(&mut Core) -> T) -> Result<T, Ended> {
        let core = self.core.take();
        let mut core = core.ok_or_else(|| Ended(ENDED_BEFORE.to_owned()))?;
        // One that panicked may be half changed, so it goes with the panic.
        let (core, value) = guarded(move || {
            let value = act(&mut core);
            (core, value)
        })?;
        self.core = Some(core);
        Ok(value)
    }
}

/// Runs `act` with its panic as an error. Nothing prints it, since a terminal may show a screen.
fn guarded<T>(act: impl FnOnce() -> T) -> Result<T, Ended> {
    HOOK.call_once(keep_panics);
    let before = RUNS_CORE.replace(true);
    let ran = panic::catch_unwind(AssertUnwindSafe(act));
    RUNS_CORE.set(before);
    ran.map_err(|payload| {
        // What a payload does when it goes is not the core's any more.
        mem::forget(payload);
        let reason = LAST_PANIC.take();
        Ended(reason.unwrap_or_else(|| NO_REASON.to_owned()))
    })
}

/// Panics outside of a core go where they went before.
fn keep_panics() {
    let others = panic::take_hook();
    panic::set_hook(Box::new(move |info| {
        if RUNS_CORE.get() {
            LAST_PANIC.set(Some(info.to_string()));
        } else {
            others(info);
        }
    }));
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use ukai_core::replay::Replay;

    use super::*;

    const WALL_MS: u64 = 1_000;
    const MISTAKE: &str = "a mistake of the core";

    #[test]
    fn a_core_that_ended_says_why_and_a_new_one_starts() {
        let start = Replay::start("");
        let mut host = Host::new(&start).unwrap();
        let ended = host.run(|_| panic!("{MISTAKE}"));
        assert!(matches!(ended, Err(Ended(why)) if why.contains(MISTAKE)));
        let after = host.handle(Time(WALL_MS), Input::Awake);
        assert!(matches!(after, Err(Ended(why)) if why == ENDED_BEFORE));
        let mut next = Host::new(&start).unwrap();
        next.handle(Time(WALL_MS), Input::Awake).unwrap();
    }

    /// Under nextest every test has a process of its own, and so a hook of its own.
    #[test]
    fn only_a_panic_of_the_core_is_kept_from_the_others() {
        let heard = Arc::new(AtomicUsize::new(0));
        let hearing = Arc::clone(&heard);
        let before = panic::take_hook();
        panic::set_hook(Box::new(move |info| {
            if info.to_string().contains(MISTAKE) {
                hearing.fetch_add(1, Ordering::Relaxed);
            } else {
                before(info);
            }
        }));
        let mut host = Host::new(&Replay::start("")).unwrap();
        assert!(host.run(|_| panic!("{MISTAKE}")).is_err());
        assert_eq!(heard.load(Ordering::Relaxed), 0);
        assert!(panic::catch_unwind(|| panic!("{MISTAKE}")).is_err());
        assert_eq!(heard.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn time_goes_on_when_somebody_sets_the_clock_back() {
        let mut host = Host::new(&Replay::start("")).unwrap();
        assert_eq!(host.now(WALL_MS, 0), Time(WALL_MS));
        assert_eq!(host.now(0, 1), Time(WALL_MS + 1));
    }
}
