//! `/rc`: the session of a tab closes here, the daemon of this machine opens
//! it, and the tab shows it there.
//!
//! The daemon is asked first, and nothing closes before nothing runs in the
//! session. Once it is closed, its lease decides whose it is: the daemon's, or
//! ours again.

use std::mem;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use makima_config::UiConfig;
use makima_domain::id::MakimaId;
use makima_lua::session_host::{DAEMONS_ALREADY, Refusal};
use makima_lua::{
    CloseReason, GiveParams, Given, LuaPort, OpenParams, OpenReason, OpenSession,
    SessionsElsewhere, Taken, TakesSessions,
};
use smol::Task;
use tracing::warn;

use crate::app::Notice;

use super::lifecycle::show_elsewhere;
use super::runtime::{SessionRuntime, install_runtime};
use super::{EventLoop, InternalEvent};

pub(super) const NO_DAEMON: &str = "this makima knows of no daemon";
pub(super) const TOO_LATE: &str = "the session is on its way to the ukai daemon already";
pub(super) const CALLED_OFF: &str = "The session stays with this makima";
pub(super) const DROPPED_WITH_SESSION: &str =
    "The session that waited for the ukai daemon is gone from this tab; /rc hands over the new one";
pub(super) const NOT_HANDED_OVER: &str = "The session stays here";
pub(super) const HANDED_OVER: &str =
    "The ukai daemon runs this session now; it goes on when you leave makima";
const STOP_HINT: &str = "/rc stop ends what runs in the background";
const CALL_OFF_HINT: &str = "/rc again calls it off";
const WAITS_FOR: &str = "The session goes to the ukai daemon after";
const STAYS_CLOSED: &str = "The session is saved, but it did not open again";
pub(super) const NOT_REACHED: &str =
    "The ukai daemon runs this session now, but this tab could not reach it";
const DAEMON_GONE: &str = "the ukai daemon is gone";
const WHAT_WAS_SENT: &str = "what you sent";
/// How often a session is looked at again that something still runs in.
const LOOK_AGAIN: Duration = Duration::from_millis(200);

static NEXT_HANDOFF: AtomicU64 = AtomicU64::new(1);

/// How far the handover of a tab's session is.
pub(super) struct Handoff {
    /// Tells it apart from one that was called off.
    id: u64,
    stage: Stage,
    stops_jobs: bool,
    /// The user knows what it waits for, and that jobs can be stopped.
    told: Told,
    /// What it does now. It ends with its tab, as it holds on to the session host.
    work: Option<Task<()>>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Stage {
    /// The daemon is asked, or something still runs.
    Waiting,
    /// The session closes, or did.
    Going,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, PartialOrd)]
enum Told {
    Nothing,
    Waits,
    Jobs,
}

/// For the runtime and the handoff with these numbers.
pub(super) struct HandoffNews {
    runtime: u64,
    handoff: u64,
    step: Step,
}

enum Step {
    /// Whether the daemon would take the session.
    Asked(Result<(), String>),
    /// What runs in it.
    Looked(Result<Given, Refusal>),
    /// What came of closing it.
    Closed(Result<Given, Refusal>),
    /// Where it is open now, and why not at the daemon.
    Opened(Result<Box<SessionRuntime>, Refusal>, Option<String>),
    /// The daemon has it, and the tab could not reach it.
    NotReached(Refusal),
}

async fn look(port: LuaPort, params: GiveParams) -> Step {
    let looked = port.give_session(params.clone()).await;
    match params.now {
        true => Step::Closed(looked),
        false => Step::Looked(looked),
    }
}

impl Handoff {
    pub(super) fn is_going(&self) -> bool {
        self.stage == Stage::Going
    }
}

impl EventLoop<'_> {
    /// Hands the session at {idx} to the daemon, or calls that off when it still
    /// waits. {stops_jobs} ends what runs in the background instead.
    pub(super) fn hand_over(&mut self, idx: usize, stops_jobs: bool) -> Result<(), String> {
        let elsewhere = self.taking().ok_or(NO_DAEMON)?;
        let runtime = &mut self.sessions[idx];
        if runtime.ctx.worker.state().is_daemons {
            return Err(DAEMONS_ALREADY.to_owned());
        }
        let id = runtime.id();
        match &mut runtime.handoff {
            Some(handoff) if handoff.is_going() => return Err(TOO_LATE.to_owned()),
            Some(handoff) if stops_jobs => {
                // The next look has it done.
                handoff.stops_jobs = true;
                return Ok(());
            }
            Some(_) => {
                runtime.end_handoff();
                runtime.app.notify(Notice::info(CALLED_OFF));
                return Ok(());
            }
            None => {}
        }
        if let Some(reason) = runtime.app.phase.refusal() {
            return Err(reason.to_owned());
        }
        runtime.begin_handoff(stops_jobs);
        self.follow_with(idx, async move {
            let asked = move || taker(&*elsewhere)?.would_take(id);
            Step::Asked(smol::unblock(asked).await)
        });
        Ok(())
    }

    fn taking(&self) -> Option<Arc<dyn SessionsElsewhere>> {
        let elsewhere = self.elsewhere.as_ref();
        elsewhere.filter(|there| there.taker().is_some()).cloned()
    }

    fn ends_after(&self) -> Option<String> {
        self.elsewhere.as_ref()?.taker()?.ends_after()
    }

    /// Goes on as after a daemon that would take the session at {idx}.
    #[cfg(test)]
    pub(super) fn hand_over_as_if_asked(&mut self, idx: usize) {
        self.sessions[idx].begin_handoff(false);
        self.look_again(idx, Duration::ZERO);
    }

    /// Has the handoff of the tab at {idx} go on with what comes of {work}.
    fn follow_with(&mut self, idx: usize, work: impl Future<Output = Step> + Send + 'static) {
        let runtime = &mut self.sessions[idx];
        let Some(handoff) = &mut runtime.handoff else {
            return;
        };
        let (runtime, id) = (runtime.generation, handoff.id);
        let internal_tx = self.internal_tx.clone();
        handoff.work = Some(smol::spawn(async move {
            let step = work.await;
            let _ = internal_tx.send(InternalEvent::Handoff(HandoffNews {
                runtime,
                handoff: id,
                step,
            }));
        }));
    }

    /// Looks what runs in the session at {idx}, after {pause}.
    fn look_again(&mut self, idx: usize, pause: Duration) {
        let runtime = &mut self.sessions[idx];
        let params = GiveParams {
            session_id: runtime.id(),
            stops_jobs: runtime
                .handoff
                .as_mut()
                .is_some_and(|handoff| mem::take(&mut handoff.stops_jobs)),
            now: false,
        };
        let port = runtime.app.lua_event_handle.clone();
        self.follow_with(idx, async move {
            smol::Timer::after(pause).await;
            look(port, params).await
        });
    }

    pub(super) fn go_on_handing_over(&mut self, news: HandoffNews) {
        let HandoffNews {
            runtime,
            handoff,
            step,
        } = news;
        let idx = self.runtime_position(runtime).filter(|idx| {
            let current = self.sessions[*idx].handoff.as_ref();
            current.is_some_and(|current| current.id == handoff)
        });
        let Some(idx) = idx else {
            // The tab is gone. The daemon keeps what it has.
            if let Step::Opened(Ok(runtime), _) = step {
                self.close(*runtime, CloseReason::Parked);
            }
            return;
        };
        match step {
            Step::Asked(Ok(())) => self.look_again(idx, Duration::ZERO),
            Step::Asked(Err(reason)) => self.give_up_handoff(idx, &reason),
            Step::Looked(Err(refusal)) => self.give_up_handoff(idx, &refusal.message),
            Step::Looked(Ok(given)) => self.wait_or_go(idx, given),
            Step::Closed(Ok(given)) if given.is_given => self.open_there(idx),
            Step::Closed(Ok(given)) => {
                // Something began at the last moment.
                let runtime = &mut self.sessions[idx];
                runtime.app.phase.end_replacement();
                if let Some(handoff) = &mut runtime.handoff {
                    handoff.stage = Stage::Waiting;
                }
                self.wait_for(idx, given);
            }
            // It may be closed by now, and what is open is answered as it is.
            Step::Closed(Err(refusal)) => self.open_here(idx, refusal.message),
            Step::Opened(Ok(runtime), kept) => self.finish_handoff(idx, *runtime, kept),
            Step::Opened(Err(refusal), kept) => {
                let runtime = &mut self.sessions[idx];
                runtime.end_handoff();
                let reasons = kept.into_iter().chain([refusal.message]);
                let why = reasons.collect::<Vec<_>>().join("; ");
                runtime.app.stay_closed(&format!("{STAYS_CLOSED}: {why}."));
            }
            Step::NotReached(refusal) => {
                let runtime = &mut self.sessions[idx];
                runtime.end_handoff();
                let text = format!("{NOT_REACHED}: {}.", refusal.message);
                runtime.app.not_reached(&text);
            }
        }
    }

    fn give_up_handoff(&mut self, idx: usize, reason: &str) {
        warn!(id = %self.sessions[idx].id(), reason, "not handed over");
        let runtime = &mut self.sessions[idx];
        runtime.end_handoff();
        let text = format!("{NOT_HANDED_OVER}: {reason}");
        runtime.app.notify(Notice::error(text));
    }

    fn wait_or_go(&mut self, idx: usize, mut given: Given) {
        let runtime = &mut self.sessions[idx];
        let app = &runtime.app;
        if app.is_sending() || app.reads_images() || app.phase.refusal().is_some() {
            given.waiting_for.push(WHAT_WAS_SENT.to_owned());
        }
        if !given.waiting_for.is_empty() || app.phase.is_rewinding() {
            return self.wait_for(idx, given);
        }
        if let Some(handoff) = &mut runtime.handoff {
            handoff.stage = Stage::Going;
        }
        // From here on what is typed waits in the input box. The draft goes with
        // the session.
        for told in runtime.app.leave_input() {
            runtime.app.notify(Notice::warn(told));
        }
        runtime.app.phase.give();
        let params = GiveParams {
            session_id: runtime.id(),
            stops_jobs: false,
            now: true,
        };
        let port = runtime.app.lua_event_handle.clone();
        self.follow_with(idx, look(port, params));
    }

    fn wait_for(&mut self, idx: usize, given: Given) {
        let Given {
            waiting_for, jobs, ..
        } = given;
        let runtime = &mut self.sessions[idx];
        let known = if jobs > 0 { Told::Jobs } else { Told::Waits };
        if let Some(handoff) = &mut runtime.handoff
            && handoff.told < known
            && !waiting_for.is_empty()
        {
            handoff.told = known;
            let hints = match known {
                Told::Jobs => format!("{STOP_HINT}, {CALL_OFF_HINT}"),
                Told::Nothing | Told::Waits => CALL_OFF_HINT.to_owned(),
            };
            let text = format!("{WAITS_FOR}: {}. {hints}.", waiting_for.join(", "));
            runtime.app.notify(Notice::info(text));
        }
        if runtime.app.goes_to_daemon.as_ref() != Some(&waiting_for) {
            runtime.app.goes_to_daemon = Some(waiting_for);
            runtime.view_dirty = true;
        }
        self.look_again(idx, LOOK_AGAIN);
    }

    /// The session is closed here. Has the daemon open it, or opens it again.
    fn open_there(&mut self, idx: usize) {
        let runtime = &self.sessions[idx];
        let Some(elsewhere) = self.taking() else {
            return self.open_here(idx, NO_DAEMON.to_owned());
        };
        let id = runtime.id();
        let cwd = runtime.app.saved().cwd().to_owned();
        let ui_config = runtime.ctx.ui_config.clone();
        let here = self.opening_here(idx);
        self.follow_with(idx, async move {
            let asked = Arc::clone(&elsewhere);
            let taken = smol::unblock(move || match taker(&*asked) {
                Ok(taker) => taker.take(id, cwd),
                Err(reason) => Taken::Refused(reason),
            });
            let kept = match taken.await {
                Taken::Refused(reason) => Some(reason),
                Taken::Taken => None,
                Taken::Unknown(reason) => {
                    warn!(%id, reason, "the daemon did not say whether it has the session");
                    None
                }
            };
            if let Some(reason) = kept {
                return Step::Opened(here.await, Some(reason));
            }
            match attach(elsewhere, id, ui_config).await {
                Ok(Some(runtime)) => Step::Opened(Ok(runtime), None),
                Ok(None) => Step::Opened(here.await, Some(DAEMON_GONE.to_owned())),
                Err(refusal) => Step::NotReached(refusal),
            }
        });
    }

    fn open_here(&mut self, idx: usize, reason: String) {
        let here = self.opening_here(idx);
        self.follow_with(idx, async move { Step::Opened(here.await, Some(reason)) });
    }

    /// Opens the session at {idx} in this process, once it is awaited.
    fn opening_here(
        &self,
        idx: usize,
    ) -> impl Future<Output = Result<Box<SessionRuntime>, Refusal>> + Send + 'static + use<> {
        let (own, fallback) = (self.own.clone(), self.focused_model());
        let id = self.sessions[idx].id();
        async move {
            let (ctx, greeting) = smol::unblock(move || own.get(fallback)).await?;
            let mut runtime = ctx
                .open(OpenParams {
                    session: OpenSession::Stored { id },
                    reason: OpenReason::Restart,
                    in_place_of: None,
                    beside: None,
                    previous: None,
                })
                .await?;
            runtime.greeting = greeting;
            Ok(runtime)
        }
    }

    /// Puts {runtime}, which has the same session, into the tab at {idx}. {kept}
    /// is why it is not the daemon's.
    fn finish_handoff(&mut self, idx: usize, mut runtime: SessionRuntime, kept: Option<String>) {
        if let Some(greeting) = runtime.greeting.take() {
            self.shown_notices.greet(&mut runtime, greeting);
        }
        let place = self.sessions[idx].app.place();
        let old = install_runtime(&mut self.sessions[idx], runtime);
        if let Err(error) = self.finish_replacement(idx, old, None) {
            warn!(error, "a tab was not replaced in full");
        }
        let ends_after = self.ends_after();
        let app = &mut self.sessions[idx].app;
        app.return_to(place);
        app.notify(match kept {
            Some(reason) => Notice::error(format!("{NOT_HANDED_OVER}: {reason}")),
            None => Notice::info(match ends_after {
                Some(ends) => format!("{HANDED_OVER}. {ends}"),
                None => HANDED_OVER.to_owned(),
            }),
        });
    }
}

fn taker(elsewhere: &dyn SessionsElsewhere) -> Result<&dyn TakesSessions, String> {
    elsewhere.taker().ok_or_else(|| NO_DAEMON.to_owned())
}

/// `None` when the daemon does not have the session, or is gone.
async fn attach(
    elsewhere: Arc<dyn SessionsElsewhere>,
    id: MakimaId,
    ui_config: UiConfig,
) -> Result<Option<Box<SessionRuntime>>, Refusal> {
    match smol::unblock(move || elsewhere.attach(id)).await? {
        Some(session) => show_elsewhere(session, id, ui_config).await.map(Some),
        None => Ok(None),
    }
}

impl SessionRuntime {
    pub(super) fn begin_handoff(&mut self, stops_jobs: bool) {
        self.handoff = Some(Handoff {
            id: NEXT_HANDOFF.fetch_add(1, Ordering::Relaxed),
            stage: Stage::Waiting,
            stops_jobs,
            told: Told::Nothing,
            work: None,
        });
        self.app.goes_to_daemon = Some(Vec::new());
        self.view_dirty = true;
    }

    pub(super) fn end_handoff(&mut self) {
        self.handoff = None;
        self.app.goes_to_daemon = None;
        self.view_dirty = true;
    }
}
