//! What `/rc` does here before and after the daemon has the session. The daemon
//! itself is in `ukai-tests/tests/daemon_workers/rc.rs`.

use std::collections::HashSet;

use makima_lua::session_host::DAEMONS_ALREADY;
use makima_lua::{SessionElsewhere, SessionsElsewhere, Taken, TakesSessions};
use makima_storage::session_lock;
use test_case::test_case;

use super::*;
use crate::app::{GIVING_IN_PROGRESS, NOT_KEPT, Phase, REPLACED};
use crate::event_loop::handoff::{
    CALLED_OFF, DROPPED_WITH_SESSION, NO_DAEMON, NOT_HANDED_OVER, NOT_REACHED,
};

/// Longer than any draft waits to be saved.
const LONG_PAUSE: Duration = Duration::from_secs(60);
const DRAFT: &str = "typed before";
const TYPED: &str = "typed before, and while it was closed";

const NOBODY: &str = "nobody is there";
const NO_WAY_THERE: &str = "the worker of the daemon does not answer";

/// A daemon that does not run.
struct NoDaemon;

impl SessionsElsewhere for NoDaemon {
    fn attach(&self, _: MakimaId) -> Result<Option<SessionElsewhere>, String> {
        Ok(None)
    }

    fn running(&self) -> HashSet<String> {
        HashSet::new()
    }

    fn busy(&self, _: MakimaId) -> Option<String> {
        None
    }

    fn taker(&self) -> Option<&dyn TakesSessions> {
        Some(self)
    }
}

impl TakesSessions for NoDaemon {
    fn would_take(&self, _: MakimaId) -> Result<(), String> {
        Err(NOBODY.to_owned())
    }

    fn take(&self, _: MakimaId, _: String) -> Taken {
        Taken::Refused(NOBODY.to_owned())
    }

    fn ends_after(&self) -> Option<String> {
        None
    }
}

/// Runs {test} with the way to a daemon that does not run.
fn with_no_daemon(test: impl FnOnce(&mut EventLoop<'_>)) {
    with_event_loop(|event_loop| {
        event_loop.elsewhere = Some(Arc::new(NoDaemon));
        test(event_loop);
    });
}

fn told(event_loop: &EventLoop<'_>, tab: usize, text: &str) -> bool {
    let notices = event_loop.sessions[tab].app.notices();
    notices.iter().any(|notice| notice.text.contains(text))
}

#[test]
fn nothing_closes_before_a_daemon_was_found() {
    with_no_daemon(|event_loop| {
        let before = event_loop.sessions[0].generation;
        event_loop.hand_over(0, false).unwrap();
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[0].handoff.is_none()
        });
        assert!(told(event_loop, 0, NOT_HANDED_OVER));
        assert_eq!(event_loop.sessions[0].generation, before);
        assert_eq!(event_loop.sessions[0].app.phase, Phase::Live);
    });
}

#[test]
fn a_session_goes_nowhere_without_a_daemon_or_from_one() {
    with_event_loop(|event_loop| {
        assert_eq!(event_loop.hand_over(0, false), Err(NO_DAEMON.to_owned()));
    });
    with_no_daemon(|event_loop| {
        event_loop.sessions[0].ctx.worker.state().is_daemons = true;
        assert_eq!(
            event_loop.hand_over(0, false),
            Err(DAEMONS_ALREADY.to_owned())
        );
    });
}

#[test]
fn asking_again_calls_it_off() {
    with_no_daemon(|event_loop| {
        event_loop.hand_over(0, false).unwrap();
        event_loop.hand_over(0, false).unwrap();
        assert!(event_loop.sessions[0].handoff.is_none());
        assert!(event_loop.sessions[0].app.goes_to_daemon.is_none());
        assert!(told(event_loop, 0, CALLED_OFF));
    });
}

/// The next session of the tab does not go to the daemon because the one before it was to.
#[test]
fn another_session_in_the_tab_ends_the_wait_with_a_word() {
    with_event_loop(|event_loop| {
        let before = event_loop.sessions[0].generation;
        event_loop.sessions[0].begin_handoff(false);
        event_loop.request_replacement(0, SessionReplacementKind::Reset);
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[0].generation != before
        });
        assert!(event_loop.sessions[0].handoff.is_none());
        assert!(told(event_loop, 0, DROPPED_WITH_SESSION));
    });
}

/// The daemon is gone after it said that it would take the session.
#[test]
fn a_closed_session_that_nobody_takes_opens_here_again_with_what_was_typed() {
    with_no_daemon(|event_loop| {
        let runtime = &mut event_loop.sessions[0];
        let (before, id) = (runtime.generation, runtime.id());
        runtime.app.input_box.set_input(DRAFT.into());
        let other = push_blank(event_loop);
        event_loop.hand_over_as_if_asked(0);
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[0].app.phase.refusal().is_some()
        });
        let app = &mut event_loop.sessions[0].app;
        app.input_box.set_input(TYPED.into());
        // Whoever stops typing for long enough has the draft saved, but not into a closed session.
        let now = Instant::now();
        app.persist_typing(now);
        app.persist_typing(now + LONG_PAUSE);
        assert!(app.draft_not_kept().is_empty());
        let told_when_leaving = app.leave_input();
        assert!(
            matches!(&told_when_leaving[..], [told] if told.contains(TYPED)),
            "{told_when_leaving:?}"
        );

        pump_until(event_loop, |event_loop| {
            event_loop.sessions[0].generation != before
        });

        let runtime = &event_loop.sessions[0];
        assert_eq!(runtime.id(), id);
        assert_eq!(runtime.app.phase, Phase::Live);
        assert_eq!(runtime.app.input_box.buffer.value(), TYPED);
        assert!(!told(event_loop, 0, REPLACED) && !told(event_loop, 0, NOT_KEPT));
        assert!(told(event_loop, 0, NOT_HANDED_OVER));
        assert!(session_lock::held(&event_loop.ctx.storage, &id).is_some());
        assert_eq!(event_loop.sessions[other].app.phase, Phase::Live);
    });
}

/// The terminal may be gone by then, and with it whatever is only told.
#[test]
fn what_is_typed_while_the_session_is_closed_is_in_the_history_when_makima_leaves() {
    with_no_daemon(|event_loop| {
        event_loop.sessions[0].app.input_box.set_input(DRAFT.into());
        event_loop.hand_over_as_if_asked(0);
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[0].app.phase == Phase::Giving
        });
        let app = &mut event_loop.sessions[0].app;
        app.remember_what_no_session_has();
        assert_eq!(app.input_box.buffer.value(), DRAFT, "the session has it");
        app.input_box.set_input(TYPED.into());
        app.remember_what_no_session_has();
        assert_eq!(app.input_box.buffer.value(), "");
        app.input_box.history_up();
        assert_eq!(app.input_box.buffer.value(), TYPED);
    });
}

/// A daemon that takes the session, and then says nothing until the test lets it go, or whose
/// session this makima cannot reach.
struct OddDaemon {
    taking: flume::Sender<()>,
    answers: flume::Receiver<()>,
}

impl SessionsElsewhere for OddDaemon {
    fn attach(&self, _: MakimaId) -> Result<Option<SessionElsewhere>, String> {
        Err(NO_WAY_THERE.to_owned())
    }

    fn running(&self) -> HashSet<String> {
        HashSet::new()
    }

    fn busy(&self, _: MakimaId) -> Option<String> {
        None
    }

    fn taker(&self) -> Option<&dyn TakesSessions> {
        Some(self)
    }
}

impl TakesSessions for OddDaemon {
    fn would_take(&self, _: MakimaId) -> Result<(), String> {
        Ok(())
    }

    fn take(&self, _: MakimaId, _: String) -> Taken {
        let _ = self.taking.send(());
        let _ = self.answers.recv();
        Taken::Taken
    }

    fn ends_after(&self) -> Option<String> {
        None
    }
}

/// Runs {test} once the daemon was asked to take the session of the first tab. It answers
/// once {test} drops the sender it gets.
fn with_daemon_taking(test: impl FnOnce(&mut EventLoop<'_>, flume::Sender<()>)) {
    with_event_loop(|event_loop| {
        let (taking, taken) = flume::unbounded();
        let (answer, answers) = flume::unbounded();
        event_loop.elsewhere = Some(Arc::new(OddDaemon { taking, answers }));
        event_loop.hand_over_as_if_asked(0);
        pump_until(event_loop, |_| !taken.is_empty());
        test(event_loop, answer);
    });
}

/// It may take minutes to answer, and what is typed meanwhile has no session.
#[test_case("exit" ; "the word")]
#[test_case("/exit" ; "the command")]
fn a_tab_that_waits_for_the_daemon_can_be_left(typed: &str) {
    with_daemon_taking(|event_loop, _answer| {
        let app = &mut event_loop.sessions[0].app;
        app.input_box.set_input(DRAFT.into());
        app.update(Msg::Key(crate::components::key(KeyCode::Enter)));
        assert_eq!(app.last_notice(), Some(GIVING_IN_PROGRESS));
        app.input_box.set_input(typed.into());
        let actions = app.update(Msg::Key(crate::components::key(KeyCode::Enter)));
        assert!(matches!(actions[..], [Action::ManualExit]));
    });
}

/// It is open there, and not saved and closed.
#[test]
fn a_session_that_the_daemon_runs_out_of_reach_is_named_so() {
    with_daemon_taking(|event_loop, answer| {
        drop(answer);
        pump_until(event_loop, |event_loop| {
            event_loop.sessions[0].handoff.is_none()
        });
        let app = &event_loop.sessions[0].app;
        assert_eq!(app.phase, Phase::WorkerLost { restarts: false });
        let told = app.chats[0].last_message_text();
        assert!(
            told.starts_with(NOT_REACHED) && told.contains(NO_WAY_THERE),
            "{told}"
        );
    });
}
