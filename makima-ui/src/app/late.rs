//! What goes on once a worker that was too busy to answer at once has answered.

use std::mem;

use makima_client::Departed;
use makima_domain::id::AgentId;
use makima_lua::{Unanswered, WORKER_GONE};
use makima_providers::ImageSource;

use super::composer::{MAYBE_SENT, with_images};
use super::{App, Notice};
use crate::components::input::Submission;
use crate::components::input::joined;
use crate::repaint::Dirty;
use crate::text_buffer::markers::with_all_markers;

pub(super) const WORKER_BUSY: &str = "The session is busy. This goes on once it has answered.";
pub(super) const WORKER_BUSY_KEY: &str = "worker_busy";
const NOT_SENT: &str = "This was not sent";
const DROPPED: &str =
    "The agent was stopped or went back, and did not get what is in the input again";
const DROPPED_KEY: &str = "dropped_prompt";
const LINE_BREAK: &str = "\n";

/// A message that left the input box, or is on its way back, and for which there
/// is no answer yet.
pub(crate) type Sent = Departed<ImageSource>;

/// Tells whether it is over.
type GoesOn = Box<dyn FnMut(&mut App) -> bool + Send>;

#[derive(Default)]
pub(super) struct LateAnswers(Vec<GoesOn>);

/// What is typed, behind a message that was not sent. Its markers count on
/// from those of the message.
fn before(text: String, images: Vec<ImageSource>, typed: Submission) -> Submission {
    let text = with_all_markers(text, images.len());
    let between = match text.is_empty() || typed.text.is_empty() {
        true => "",
        false => LINE_BREAK,
    };
    joined(Submission { text, images }, typed, between)
}

impl App {
    /// Has {then} go on with an answer, now or when it comes. It is dropped when the tab goes, so this is
    /// for no text of the user: those go through [`super::outbox`], as does all that a session is asked.
    pub(crate) fn once_answered<T: 'static>(
        &mut self,
        answer: Result<T, Unanswered<T>>,
        then: impl FnOnce(&mut Self, Result<T, String>) + Send + 'static,
    ) {
        let mut late = match answer {
            Ok(answer) => return then(self, Ok(answer)),
            Err(Unanswered::Refused(error)) => return then(self, Err(error)),
            Err(Unanswered::Late(late)) => late,
        };
        self.notify(Notice::info(WORKER_BUSY).key(WORKER_BUSY_KEY));
        let mut then = Some(then);
        self.late.0.push(Box::new(move |app: &mut Self| {
            let Some(answer) = late.poll() else {
                return false;
            };
            if let Some(then) = then.take() {
                then(app, answer);
            }
            true
        }));
    }

    /// Puts something in front of what is typed in {chat}, which need not be in front.
    pub(super) fn put_before(
        &mut self,
        chat: Option<AgentId>,
        text: String,
        images: Vec<ImageSource>,
    ) {
        if text.is_empty() && images.is_empty() {
            return;
        }
        if chat == self.loaded_chat {
            let typed = self.input_box.typed();
            return self.show_typed(before(text, images, typed));
        }
        self.change_parked(chat, |input| {
            let typed = input.typed();
            input.replace(before(text, images, typed));
        });
    }

    /// Goes on with whatever was answered meanwhile, and tells whether
    /// something was. An answer comes before the events that follow from it, so
    /// this runs before each of them is looked at.
    pub(crate) fn take_late_answers(&mut self) -> bool {
        let waiting = mem::take(&mut self.late.0);
        let before = waiting.len();
        let mut still = Vec::with_capacity(before);
        for mut one in waiting {
            if !one(self) {
                still.push(one);
            }
        }
        let is_news = still.len() < before;
        // One that went on may wait for another answer now.
        still.append(&mut self.late.0);
        self.late.0 = still;
        is_news
    }

    /// As [`Self::give_back`], for a message that was typed in {chat}, which
    /// need not be in front any more.
    pub(super) fn give_back_to(
        &mut self,
        chat: Option<AgentId>,
        text: String,
        images: Vec<ImageSource>,
        error: &str,
    ) {
        if chat == self.loaded_chat {
            return self.give_back(text, images, error);
        }
        self.put_before(chat, text, images);
        if error == WORKER_GONE {
            return self.tell_in_chat(chat, format!("{error}. {MAYBE_SENT}"));
        }
        match chat.or_else(|| self.chats[0].agent_id) {
            Some(agent) => self.notify_not_sent(agent, error),
            None => self.notify(Notice::error(error.to_owned())),
        }
    }

    /// Puts what was sent and then refused back into the input, before what the
    /// user writes by now.
    pub(crate) fn give_back(&mut self, text: String, images: Vec<ImageSource>, error: &str) {
        if error == WORKER_GONE {
            let mut told = format!("{error}. {MAYBE_SENT}");
            if self.input_box.is_empty() {
                self.show_typed(Submission { text, images });
            } else {
                told += &format!("{}:\n{text}", with_images(images.len()));
            }
            return self.tell_in_chat(self.loaded_chat, told);
        }
        self.put_before(self.loaded_chat, text, images);
        self.notify(Notice::error(format!("{error}. {NOT_SENT}")));
    }

    /// Puts what its agent dropped before it took it below what is typed in {chat}.
    pub(super) fn take_back_dropped(&mut self, chat: Option<AgentId>, dropped: Submission) {
        if chat == self.loaded_chat {
            self.refresh_at_ref_labels(&dropped.text);
            self.input_box.put_stopped(dropped);
            self.pending_dirty |= Dirty::YES;
        } else {
            self.change_parked(chat, |input| input.put_stopped(dropped));
        }
        self.notify(Notice::info(DROPPED).key(DROPPED_KEY));
    }
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use crossterm::event::{KeyCode, KeyEvent};
    use makima_domain::id::MakimaId;
    use makima_lua::{AskAnswer, Passed};
    use makima_protocol::acp::{SESSION_CANCEL, SESSION_PROMPT};
    use makima_protocol::ask::AnswerKey;
    use makima_protocol::method::{
        COMMANDS_RUN, PLAN_READ, REFERENCES_EXPAND, SESSION_SYNC, SESSION_WAKE,
    };
    use makima_providers::ImageMediaType;
    use serde_json::{Value, json};
    use test_case::test_case;

    use super::super::Msg;
    use super::super::outbox::test_support::FarEnd;
    use super::super::outbox::{ForLoop, MOST_AT_ONCE};
    use super::super::tests::test_app;
    use super::*;

    const TEXT: &str = "what was typed";
    const TYPED: &str = "typed since";
    const REFUSED: &str = "the agent is gone";
    /// So much more than what the keys of a test hear.
    const BURST: usize = 8 * MOST_AT_ONCE;
    const OTHER_NOTICE: &str = "something else";

    fn image() -> ImageSource {
        ImageSource::new(ImageMediaType::Png, "aW1n".into())
    }

    fn send(app: &mut App, text: &str) {
        let agent = app.agent_in(None);
        let sent = Submission {
            text: text.to_owned(),
            images: vec![image()],
        };
        app.send(agent, sent, true).unwrap();
        app.keep_draft();
    }

    #[test]
    fn what_is_on_its_way_when_the_tab_goes_is_the_draft() {
        const DELIVERED: &str = "the worker has this";
        const TEXT: &str = "what was @skill:typed";
        let mut app = test_app();
        let worker = app.far_end();
        send(&mut app, DELIVERED);
        send(&mut app, TEXT);
        let expanding = worker.asked(REFERENCES_EXPAND).unwrap();
        app.input_box.set_input(TYPED.into());
        assert!(app.is_sending());
        let draft = format!("{TEXT}\n{TYPED}");
        // Also for when this process is killed.
        app.persist_input();
        app.follow_saved();
        let kept = app.typed_journal();
        assert_eq!(
            kept.draft(None).map(|draft| draft.text()),
            Some(draft.as_str())
        );

        let told = app.leave_input();
        assert!(!app.is_sending());
        assert_eq!(told.len(), 2);
        assert!(told[0].contains(DELIVERED), "{told:?}");
        assert!(
            told[1].contains(TEXT) && !told[1].contains(TYPED),
            "{told:?}"
        );
        worker.answers(expanding, &json!({ "text": TEXT }));
        app.hear_lines();
        let sent = worker.asked(SESSION_PROMPT);
        assert!(sent.is_none(), "it is a draft, and was sent nevertheless");
        app.follow_saved();
        let left = app.typed_journal();
        let kept = left.draft(None).unwrap();
        let with_marker = format!("{TEXT} [Image 1]\n{TYPED}");
        assert_eq!(
            (kept.text(), kept.images().len()),
            (with_marker.as_str(), 1)
        );

        let mut again = test_app();
        let journal = again.journal().unwrap();
        journal.set_draft(
            MakimaId::generate(),
            None,
            Some(draft.clone()),
            Some(kept.images().to_vec()),
        );
        again.restore_resumed_session();
        let marked = format!("{draft} [Image 1]");
        assert_eq!(again.input_box.buffer.value(), marked);
        assert_eq!(again.input_box.pending_images().len(), 1);
    }

    /// The user sends this, as with Enter.
    fn enter(app: &mut App, text: &str) -> Result<(), String> {
        app.input_box.set_input(text.into());
        let agent = app.agent_in(None);
        let typed = app.input_box.typed();
        app.send_submission(Some(agent), typed).map(|_| ())
    }

    #[test]
    fn a_link_that_breaks_while_a_message_is_sent_loses_none_before_it() {
        const FIRST: &str = "the @skill:first";
        let mut app = test_app();
        let mut worker = app.far_end();
        enter(&mut app, FIRST).unwrap();
        worker.breaks_meanwhile();
        assert_eq!(enter(&mut app, TEXT), Err(WORKER_GONE.to_owned()));
        assert_eq!(app.input_box.buffer.value(), TEXT);
        assert!(app.main_chat().last_message_text().contains(FIRST));
        assert!(!app.is_sending());
    }

    /// As when `/rc` is called off at the last moment. The agent would wait without end.
    #[test]
    fn what_an_agent_asked_can_be_answered_after_the_input_was_left() {
        const REQUEST: &str = "ask-1";
        let mut app = test_app();
        let worker = app.far_end();
        let ask = AnswerKey {
            agent_id: app.agent_in(None),
            ask_id: MakimaId::generate(),
        };
        worker.asks(&app.state.id.to_string(), REQUEST, &ask);
        assert!(app.hear_lines());
        assert!(!worker.has_answer(REQUEST), "the user did not answer yet");
        app.leave_input();
        app.answer(ask, AskAnswer::Answers(json!({})));
        assert!(worker.has_answer(REQUEST));
    }

    #[test]
    fn a_command_that_runs_when_the_link_breaks_is_told() {
        let mut app = test_app();
        let mut worker = app.far_end();
        let agent = app.agent_in(None);
        app.run_command(Some(agent), "/deploy".to_owned(), Vec::new());
        let synced = worker.asked(SESSION_SYNC).unwrap();
        worker.answers(synced, &json!({}));
        assert!(app.hear_lines() && !app.is_sending() && app.runs_command());
        worker.breaks();
        app.hear_lines();
        assert!(!app.runs_command());
        let told = app.last_notice().unwrap();
        assert!(told.contains("while this command ran"), "{told}");
        assert!(app.input_box.is_empty());
    }

    /// Else the next Enter would send it once more.
    #[test]
    fn a_message_leaves_the_field_although_the_one_before_is_refused_meanwhile() {
        const FIRST: &str = "the @skill:first";
        let mut app = test_app();
        let worker = app.far_end();
        enter(&mut app, FIRST).unwrap();
        worker.refuses_meanwhile(worker.asked(REFERENCES_EXPAND).unwrap(), REFUSED);
        enter(&mut app, TEXT).unwrap();
        assert_eq!(app.input_box.buffer.value(), FIRST);
        assert!(app.is_sending(), "the second one is on its way");
    }

    #[test]
    fn an_answer_that_comes_late_is_gone_on_with_once() {
        let mut app = test_app();
        let (reply, late) = Unanswered::late_for_test();
        app.once_answered(Err(late), |app, title: Result<String, String>| {
            app.input_box.set_input(title.unwrap());
        });
        assert!(app.last_notice().unwrap().contains(WORKER_BUSY));
        assert!(!app.take_late_answers());
        assert!(app.input_box.is_empty());

        reply.send(Ok(TEXT.to_owned())).unwrap();

        assert!(app.take_late_answers());
        assert_eq!(app.input_box.buffer.value(), TEXT);
        assert!(!app.take_late_answers());
    }

    /// Takes {text} out of the queue of {agent}, to edit it. Gives the request.
    fn take_out(app: &mut App, worker: &FarEnd, agent: AgentId, text: &str) -> i64 {
        const ENTRY: u64 = 7;
        worker.queues(agent, ENTRY, text);
        app.hear_lines();
        let id = json!({ "submission": ENTRY }).to_string();
        app.take_out(agent, &id, true);
        worker.asked_to_give_back().unwrap()
    }

    #[test]
    fn a_queued_message_goes_back_to_the_chat_it_was_taken_in() {
        let mut app = test_app();
        let worker = app.far_end();
        let child = AgentId::generate();
        app.swap_input(Some(child));
        let request = take_out(&mut app, &worker, child, TEXT);
        assert!(app.is_sending(), "leaving waits for it");
        app.swap_input(None);
        let removed = Submission {
            text: TEXT.to_owned(),
            images: vec![image()],
        };
        worker.gives_back(request, Some(&removed));
        assert!(app.hear_lines());
        assert!(!app.is_sending() && app.input_box.is_empty());
        app.swap_input(Some(child));
        let marked = Submission {
            text: format!("{TEXT} [Image 1]"),
            ..removed
        };
        assert!(app.input_box.typed() == marked);
    }

    /// Or it would be sent twice.
    #[test]
    fn a_message_that_went_out_behind_another_chat_is_no_draft() {
        const TEXT: &str = "what was @skill:typed";
        let mut app = test_app();
        app.persist_input();
        let worker = app.far_end();
        send(&mut app, TEXT);
        app.swap_input(Some(AgentId::generate()));
        let draft = |app: &App| {
            let kept = app.journal().unwrap().projection();
            kept.draft(None).map(|draft| draft.text().to_owned())
        };
        assert_eq!(draft(&app).as_deref(), Some(TEXT));
        let expanding = worker.asked(REFERENCES_EXPAND).unwrap();
        worker.answers(expanding, &json!({ "text": TEXT }));
        assert!(app.hear_lines());
        assert_eq!(draft(&app), None);
        assert!(app.is_sending(), "the worker did not take it yet");
        let agent = app.agent_in(None);
        worker.admits(worker.asked(SESSION_PROMPT).unwrap(), agent);
        assert!(app.hear_lines() && !app.is_sending());
    }

    #[test]
    fn who_leaves_hears_of_a_queued_message_that_was_taken_back() {
        let mut app = test_app();
        let worker = app.far_end();
        let agent = app.agent_in(None);
        take_out(&mut app, &worker, agent, TEXT);
        let kept = app.journal().unwrap().projection();
        let kept = kept.draft(None).map(|draft| draft.text());
        assert_eq!(kept, Some(TEXT), "it is kept before the worker lets go");
        let told = app.leave_input().join("\n");
        assert!(told.contains(MAYBE_SENT) && told.contains(TEXT), "{told}");
    }

    /// A session that another process did not take after all goes on here.
    #[test]
    fn a_tab_that_stays_after_all_hears_what_it_asked() {
        let mut app = test_app();
        let worker = app.far_end();
        let agent = app.agent_in(None);
        let (sender, woken) = flume::unbounded();
        app.ask_later(
            |calls| calls.wake(agent),
            move |_, result| sender.send(result).unwrap(),
        );
        let waking = worker.asked(SESSION_WAKE).unwrap();
        app.leave_input();
        worker.answers(waking, &json!(null));
        assert!(app.hear_lines());
        assert_eq!(woken.try_recv(), Ok(Ok(())));
    }

    /// The client drops lines for a connection that is gone.
    #[test]
    fn the_first_question_of_a_tab_goes_over_the_connection_that_is_there() {
        let mut app = test_app();
        let worker = app.far_end_over(2);
        let agent = app.agent_in(None);
        app.ask_later(|calls| calls.wake(agent), |_, _| {});
        assert!(worker.asked(SESSION_WAKE).is_some());
    }

    /// A plugin could undo what its command did, as with a preview that is cancelled.
    #[test]
    fn what_a_part_of_the_screen_said_goes_out_before_a_command() {
        let mut app = test_app();
        let worker = app.far_end();
        worker.methods();
        let desk = app.desk().unwrap().clone();
        let telling = desk.calls().save();
        let told = telling.method;
        desk.tell(telling);
        app.run_command(None, "/theme".to_owned(), Vec::new());
        assert_eq!(worker.methods()[..2], [told, COMMANDS_RUN]);
    }

    /// Its text may be nowhere else.
    #[test]
    fn whoever_asked_hears_of_a_link_that_breaks_and_of_one_that_is_gone() {
        let mut app = test_app();
        let worker = app.far_end();
        let agent = app.agent_in(None);
        let (sender, woken) = flume::unbounded();
        let gone = Ok(Err(WORKER_GONE.to_owned()));
        for is_lost in [false, true] {
            let sender = sender.clone();
            app.ask_later(
                |calls| calls.wake(agent),
                move |_, result| sender.send(result).unwrap(),
            );
            if !is_lost {
                worker.loses();
            }
            app.hear_lines();
            assert_eq!(woken.try_recv(), gone);
        }
        app.take_out(agent, "1", false);
        assert_eq!(app.last_notice(), Some(WORKER_GONE));
    }

    #[test]
    fn what_was_refused_late_is_not_lost() {
        let mut app = test_app();
        app.give_back(TEXT.to_owned(), Vec::new(), REFUSED);
        assert_eq!(app.input_box.buffer.value(), TEXT);

        app.input_box.set_input("something new".into());
        let image = ImageSource::new(ImageMediaType::Png, "aW1n".into());
        app.give_back(TEXT.to_owned(), vec![image], REFUSED);
        let typed = app.input_box.typed();
        assert_eq!(typed.text, format!("{TEXT} [Image 1]\nsomething new"));
        assert_eq!(typed.images.len(), 1);
        let notice = app.last_notice().unwrap();
        assert!(notice.contains(REFUSED) && notice.contains(NOT_SENT));
    }

    /// It ended between taking the message and saying so, or before.
    #[test]
    fn what_a_lost_worker_may_have_is_not_called_unsent() {
        let mut app = test_app();
        for typed in ["", "something new"] {
            app.input_box.set_input(typed.into());
            app.give_back(TEXT.to_owned(), Vec::new(), WORKER_GONE);
            // Nobody draws a notice any more.
            let told = app.chats[0].last_message_text();
            assert!(told.contains(MAYBE_SENT), "{told}");
            assert_eq!(told.contains(TEXT), !typed.is_empty(), "{told}");
            let notice = app.last_notice().unwrap();
            assert!(
                notice.contains(MAYBE_SENT) && !notice.contains(NOT_SENT),
                "{notice}"
            );
        }
    }

    /// An event of the main agent, as the wire has it.
    fn settles(app: &App) -> Passed {
        let event = json!({
            "session_id": app.state.id,
            "event": { "type": "queue_settled" },
        });
        Passed::Event(Box::new(serde_json::from_value(event).unwrap()))
    }

    /// The answer comes while a key is handled, and an event is in front of what is behind it. Nothing of
    /// that is lost, and nothing goes before the event.
    #[test]
    fn what_is_heard_while_a_key_is_handled_waits_behind_the_event() {
        const REASON: &str = "no such agent";
        let mut app = test_app();
        let worker = app.far_end();
        send(&mut app, TEXT);
        let prompt = worker.asked(SESSION_PROMPT).unwrap();
        worker.passes_meanwhile(settles(&app));
        worker.refuses_meanwhile(prompt, REASON);
        let agent = app.agent_in(None);
        // Nobody answers this one, so all of that is heard.
        app.ask(|calls| calls.read_plan(agent, true), |_, _| {});
        assert!(app.is_sending(), "nothing changes while the key is handled");
        assert!(!app.input_box.buffer.value().contains(TEXT));

        app.hear_lines();
        assert!(!app.input_box.buffer.value().contains(TEXT));
        assert!(matches!(app.take_for_loop(), Some(ForLoop::Event(_))));
        app.hear_lines();
        assert!(app.input_box.buffer.value().contains(TEXT));
        assert!(app.take_for_loop().is_none());
    }

    impl App {
        /// One turn of the event loop.
        fn take_loops_turn(&mut self) {
            self.hear_some_lines(Instant::now());
            while self.take_for_loop().is_some() {
                self.go_on_with_heard();
            }
        }
    }

    /// A script says hundreds of things in a moment. A key did not take effect before all of that was heard.
    #[test_case(true ; "that_the_agent_takes")]
    #[test_case(false ; "that_is_refused")]
    fn a_message_does_not_wait_for_all_that_was_said_before(is_taken: bool) {
        let mut app = test_app();
        let worker = app.far_end();
        for _ in 0..BURST {
            worker.passes(settles(&app));
        }
        enter(&mut app, TEXT).unwrap();
        let prompt = worker.asked(SESSION_PROMPT).unwrap();
        assert!(app.input_box.is_empty() && app.is_sending());
        assert_eq!(app.last_notice(), None, "the worker is not busy");
        match is_taken {
            true => worker.admits(prompt, app.agent_in(None)),
            false => worker.refuses(prompt, REFUSED),
        }
        app.take_loops_turn();
        assert!(app.is_sending(), "the answer has its turn too");
        while app.is_sending() {
            app.take_loops_turn();
        }
        assert_eq!(app.input_box.buffer.value().contains(TEXT), !is_taken);
    }

    #[test]
    fn a_stop_does_not_wait_for_all_that_was_said_before() {
        let mut app = test_app();
        let worker = app.far_end();
        let agent = app.agent_in(None);
        worker.queues(agent, 1, TEXT);
        app.hear_lines();
        for _ in 0..BURST {
            worker.passes(settles(&app));
        }
        assert!(app.stop_agent(agent), "it goes on when the worker answers");
        assert!(worker.methods().iter().any(|it| it == SESSION_CANCEL));
        assert_eq!(app.last_notice(), None);
        let id = json!({ "submission": 1 }).to_string();
        app.take_out(agent, &id, true);
        assert!(worker.asked_to_give_back().is_some());
        assert_eq!(app.last_notice(), None);
        assert!(app.is_sending());
        app.take_loops_turn();
        assert!(app.hear_lines(), "there is more, for later turns");
    }

    /// The loop does not take events of a tab that goes.
    #[test]
    fn what_came_back_behind_an_event_is_the_draft_when_the_tab_goes() {
        let mut app = test_app();
        let worker = app.far_end();
        send(&mut app, TEXT);
        let prompt = worker.asked(SESSION_PROMPT).unwrap();
        worker.passes(settles(&app));
        worker.refuses(prompt, REFUSED);
        app.leave_input();
        app.follow_saved();
        let kept = app.typed_journal();
        let texts = kept.draft(None).map(|draft| draft.text());
        assert_eq!(texts.map(|text| text.matches(TEXT).count()), Some(1));
    }

    /// Something that goes on at the end of a tab may ask the worker, and hear more meanwhile.
    #[test]
    fn what_is_heard_while_a_tab_goes_is_not_lost() {
        let mut app = test_app();
        let worker = app.far_end();
        send(&mut app, TEXT);
        let prompt = worker.asked(SESSION_PROMPT).unwrap();
        let agent = app.agent_in(None);
        app.ask_later(
            |calls| calls.read_plan(agent, true),
            move |app, _| app.ask(|calls| calls.read_plan(agent, true), |_, _| {}),
        );
        let plan = worker.asked(PLAN_READ).unwrap();
        worker.passes(settles(&app));
        worker.refuses(plan, REFUSED);
        worker.passes_meanwhile(settles(&app));
        worker.refuses_meanwhile(prompt, REFUSED);
        app.follow_lines();
        app.follow_past_loop();
        assert!(app.input_box.buffer.value().contains(TEXT));
        for _ in 0..2 {
            assert!(matches!(app.take_for_loop(), Some(ForLoop::Event(_))));
        }
        assert!(app.take_for_loop().is_none());
    }

    /// The rest of the session goes on, and the user hears once that something of it is missing.
    #[test_case(&json!({ "t": "nothing" }) ; "a_kind_that_is_unknown")]
    #[test_case(&json!({ "t": "msg" }) ; "a_record_that_is_cut_off")]
    #[test_case(&json!({ "t": "group", "records": [] }) ; "a_group_of_nothing")]
    fn a_record_that_nobody_can_read_is_told_once(record: &Value) {
        let mut app = test_app();
        let worker = app.far_end();
        let told = |app: &App| {
            app.last_notice()
                .is_some_and(|it| it.contains("Open it again"))
        };
        worker.records(record);
        app.follow_lines();
        assert!(told(&app));
        app.notify(Notice::info(OTHER_NOTICE));
        worker.records(record);
        app.follow_lines();
        assert!(!told(&app), "once is enough");
    }

    /// It is on its way when the link breaks, or given without one. Nobody is asked twice.
    #[test_case(true ; "on_its_way")]
    #[test_case(false ; "without_a_link")]
    fn an_answer_counts_although_the_link_was_lost(on_its_way: bool) {
        const ASKED: &str = "ask-1";
        const AGAIN: &str = "ask-2";
        let mut app = test_app();
        let mut worker = app.far_end();
        let ask = AnswerKey {
            agent_id: app.agent_in(None),
            ask_id: MakimaId::generate(),
        };
        let session = app.state.id.to_string();
        worker.asks(&session, ASKED, &ask);
        app.hear_lines();
        assert!(app.form_active());
        if !on_its_way {
            worker.loses();
            app.hear_lines();
        }
        app.pause();
        // The first option of the question.
        app.update(Msg::Key(KeyEvent::from(KeyCode::Enter)));
        assert_eq!(worker.has_answer(ASKED), on_its_way);
        assert!(!app.form_active());
        worker.breaks();
        worker.asks(&session, AGAIN, &ask);
        app.hear_lines();
        assert!(worker.has_answer(AGAIN));
        assert!(!app.awaiting_input());
    }

    /// Another client may be able to show it, and nobody else says so.
    #[test]
    fn an_ask_that_cannot_be_read_is_refused() {
        const REQUEST: &str = "ask-1";
        let mut app = test_app();
        let worker = app.far_end();
        let ask = AnswerKey {
            agent_id: app.agent_in(None),
            ask_id: MakimaId::generate(),
        };
        let session = app.state.id.to_string();
        worker.asks_unreadably(&session, REQUEST, &ask);
        app.follow_lines();
        assert!(worker.has_refusal(REQUEST));
        assert!(!app.permission_active());
    }

    #[test_case("a [Image 1]", "b [Image 1]", "a [Image 1]\nb [Image 2]" ; "both_with_markers")]
    #[test_case("a", "b [Image 1]", "a [Image 1]\nb [Image 2]" ; "a_message_without_its_marker")]
    #[test_case("", "b [Image 1]", "[Image 1]\nb [Image 2]" ; "only_an_image")]
    fn what_comes_back_goes_first_and_the_typed_markers_count_on(
        back: &str,
        typed: &str,
        expected: &str,
    ) {
        let (returned, mine) = (
            image(),
            ImageSource::new(ImageMediaType::Png, "bWluZQ==".into()),
        );
        let typed = Submission {
            text: typed.into(),
            images: vec![mine.clone()],
        };
        let both = super::before(back.into(), vec![returned.clone()], typed);
        assert_eq!(both.text, expected);
        assert_eq!(both.images, [returned, mine]);
    }
}
