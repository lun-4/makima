//! What goes on once a worker that was too busy to answer at once has answered.

use std::mem;

use makima_client::{Departed, Whereabouts};
use makima_domain::id::AgentId;
use makima_lua::{DroppedPrompt, Unanswered, WORKER_GONE};
use makima_providers::ImageSource;

use super::composer::{MAYBE_SENT, with_images};
use super::{App, Notice};
use crate::components::input::Submission;

const WORKER_BUSY: &str = "The session is busy. This goes on once it has answered.";
const WORKER_BUSY_KEY: &str = "worker_busy";
const NOT_SENT: &str = "This was not sent";
const DROPPED: &str =
    "The agent was stopped or went back, and did not get what is in the input again";
const DROPPED_KEY: &str = "dropped_prompt";

/// A message that left the input box, or is on its way back, and for which there
/// is no answer yet.
pub(crate) type Sent = Departed<ImageSource>;

struct Waiting {
    /// Tells whether it is over.
    go_on: Box<dyn FnMut(&mut App) -> bool + Send>,
    is_sending: bool,
}

#[derive(Default)]
pub(super) struct LateAnswers(Vec<Waiting>);

/// What is typed, behind a message that was not sent.
fn before(text: String, mut images: Vec<ImageSource>, typed: Submission) -> Submission {
    images.extend(typed.images);
    let text = match (text.is_empty(), typed.text.is_empty()) {
        (_, true) => text,
        (true, false) => typed.text,
        (false, false) => format!("{text}\n{}", typed.text),
    };
    Submission { text, images }
}

impl App {
    /// Has {then} go on with an answer, now or when it comes.
    ///
    /// For a message of the user use [`Self::once_taken`]: {then} is dropped
    /// when the tab goes.
    pub(crate) fn once_answered<T: 'static>(
        &mut self,
        answer: Result<T, Unanswered<T>>,
        then: impl FnOnce(&mut Self, Result<T, String>) + Send + 'static,
    ) {
        self.once(answer, None, then);
    }

    /// As [`Self::once_answered`], for the way of {sent} to its agent. When the
    /// tab goes before the answer comes, [`Self::leave_input`] keeps it.
    pub(crate) fn once_taken<T: 'static>(
        &mut self,
        answer: Result<T, Unanswered<T>>,
        sent: Sent,
        then: impl FnOnce(&mut Self, Result<T, String>) + Send + 'static,
    ) {
        let is_late = matches!(answer, Err(Unanswered::Late(_)));
        if is_late
            && sent.whereabouts == Whereabouts::Here
            && let Some(client) = &self.session_client
        {
            // The user sent it, so the session is no blank one to forget.
            client.save();
        }
        let departed = is_late.then(|| self.drafts.depart(sent));
        self.once(answer, departed, then);
    }

    /// As [`Self::once_taken`], for what {ask} is to bring back. It is kept as the
    /// draft before that, as it is nowhere else once the worker let go of it.
    pub(super) fn once_back<T: 'static>(
        &mut self,
        sent: Sent,
        ask: impl FnOnce() -> Result<T, Unanswered<T>>,
        then: impl FnOnce(&mut Self, Result<T, String>) + Send + 'static,
    ) {
        let chat = sent.chat;
        let departed = self.drafts.depart(sent);
        self.keep_draft_of(chat);
        self.once(ask(), Some(departed), then);
    }

    fn settle<T>(
        &mut self,
        departed: Option<u64>,
        answer: Result<T, String>,
        then: impl FnOnce(&mut Self, Result<T, String>),
    ) {
        let chat = departed.and_then(|departed| self.drafts.settle(departed));
        then(self, answer);
        if let Some(chat) = chat {
            self.keep_draft_of(chat);
        }
    }

    fn once<T: 'static>(
        &mut self,
        answer: Result<T, Unanswered<T>>,
        departed: Option<u64>,
        then: impl FnOnce(&mut Self, Result<T, String>) + Send + 'static,
    ) {
        let mut late = match answer {
            Ok(answer) => return self.settle(departed, Ok(answer), then),
            Err(Unanswered::Refused(error)) => return self.settle(departed, Err(error), then),
            Err(Unanswered::Late(late)) => late,
        };
        self.notify(Notice::info(WORKER_BUSY).key(WORKER_BUSY_KEY));
        let mut then = Some(then);
        let go_on = Box::new(move |app: &mut Self| {
            let Some(answer) = late.poll() else {
                return false;
            };
            if let Some(then) = then.take() {
                app.settle(departed, answer, then);
            }
            true
        });
        self.late.0.push(Waiting {
            go_on,
            is_sending: departed.is_some(),
        });
    }

    /// Whether a message is on its way that nobody has answered for.
    pub(crate) fn is_sending(&self) -> bool {
        self.drafts.departed().next().is_some()
    }

    /// Puts what never reached the worker back in front of what is typed, and
    /// hands out what may have.
    pub(super) fn take_back_sent(&mut self) -> Vec<Sent> {
        self.late.0.retain(|waiting| !waiting.is_sending);
        let sent = self.drafts.recall().into_iter();
        let (unsent, delivered): (Vec<Sent>, Vec<Sent>) =
            sent.partition(|sent| sent.whereabouts == Whereabouts::Here);
        let (unsent, elsewhere): (Vec<Sent>, Vec<Sent>) = unsent
            .into_iter()
            .partition(|sent| sent.chat == self.loaded_chat);
        for sent in elsewhere.into_iter().rev() {
            self.change_parked(sent.chat, |input| {
                let typed = input.typed();
                input.replace(before(sent.text, sent.pictures, typed));
            });
        }
        if unsent.is_empty() {
            return delivered;
        }
        let typed = self.input_box.typed();
        let mut texts = Vec::with_capacity(unsent.len() + 1);
        let mut images = Vec::new();
        let unsent = unsent.into_iter().map(|sent| (sent.text, sent.pictures));
        for (text, attached) in unsent.chain([(typed.text, typed.images)]) {
            if !text.is_empty() {
                texts.push(text);
            }
            images.extend(attached);
        }
        self.show_typed(Submission {
            text: texts.join("\n"),
            images,
        });
        delivered
    }

    /// Goes on with whatever was answered meanwhile, and tells whether
    /// something was. An answer comes before the events that follow from it, so
    /// this runs before each of them is looked at.
    pub(crate) fn take_late_answers(&mut self) -> bool {
        let waiting = mem::take(&mut self.late.0);
        let before = waiting.len();
        let mut still = Vec::with_capacity(before);
        for mut one in waiting {
            if !(one.go_on)(self) {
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
        self.change_parked(chat, |input| {
            let typed = input.typed();
            input.replace(before(text, images, typed));
        });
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
        let typed = self.input_box.typed();
        self.show_typed(before(text, images, typed));
        self.notify(Notice::error(format!("{error}. {NOT_SENT}")));
    }

    /// Puts what {agent} dropped before it took it behind what is typed in its
    /// chat.
    pub(crate) fn take_back_dropped(&mut self, dropped: DroppedPrompt) {
        let DroppedPrompt {
            agent,
            text,
            images,
        } = dropped;
        let chat = self.chat_key(agent);
        let behind =
            |typed: Submission| before(typed.text, typed.images, Submission { text, images });
        if chat == self.loaded_chat {
            let typed = self.input_box.typed();
            self.show_typed(behind(typed));
        } else {
            self.change_parked(chat, |input| {
                let typed = input.typed();
                input.replace(behind(typed));
            });
        }
        self.notify(Notice::info(DROPPED).key(DROPPED_KEY));
    }
}

#[cfg(test)]
mod tests {
    use makima_agent::journal::Draft;
    use makima_domain::id::MakimaId;
    use makima_lua::Removed;
    use makima_providers::ImageMediaType;

    use super::super::tests::test_app;
    use super::*;

    const TEXT: &str = "what was typed";
    const TYPED: &str = "typed since";
    const REFUSED: &str = "the agent is gone";

    fn send(app: &mut App, text: &str, is_delivered: bool) -> flume::Sender<Result<(), String>> {
        let (reply, late) = Unanswered::late_for_test();
        let sent = Sent {
            text: text.to_owned(),
            pictures: vec![ImageSource::new(ImageMediaType::Png, "aW1n".into())],
            whereabouts: match is_delivered {
                true => Whereabouts::WithWorker,
                false => Whereabouts::Here,
            },
            chat: None,
        };
        app.once_taken(Err(late), sent, |_, _: Result<(), String>| {
            panic!("it is a draft, and was sent nevertheless")
        });
        reply
    }

    #[test]
    fn what_is_on_its_way_when_the_tab_goes_is_the_draft() {
        const DELIVERED: &str = "the worker has this";
        let mut app = test_app();
        let expanded = send(&mut app, TEXT, false);
        let _admitted = send(&mut app, DELIVERED, true);
        app.input_box.set_input(TYPED.into());
        assert!(app.is_sending());
        let draft = format!("{TEXT}\n{TYPED}");
        // Also for when this process is killed.
        app.persist_input();
        app.refresh_session_projection();
        let kept = app.session_projection();
        assert_eq!(kept.draft(None).map(Draft::text), Some(draft.as_str()));

        let told = app.leave_input();
        assert!(!app.is_sending());
        assert_eq!(told.len(), 2);
        assert!(told[0].contains(DELIVERED), "{told:?}");
        assert!(
            told[1].contains(TEXT) && !told[1].contains(TYPED),
            "{told:?}"
        );
        let _ = expanded.send(Ok(()));
        assert!(!app.take_late_answers());
        app.refresh_session_projection();
        let left = app.session_projection();
        let kept = left.draft(None).unwrap();
        assert_eq!((kept.text(), kept.images().len()), (draft.as_str(), 1));

        let mut again = test_app();
        let journal = again.journal().unwrap();
        journal.set_draft(
            MakimaId::generate(),
            None,
            Some(draft.clone()),
            Some(kept.images().to_vec()),
        );
        again.restore_resumed_session();
        assert_eq!(again.input_box.buffer.value(), draft);
        assert_eq!(again.input_box.pending_images().len(), 1);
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

    #[test]
    fn a_queued_message_goes_back_to_the_chat_it_was_taken_in() {
        let mut app = test_app();
        let child = Some(AgentId::generate());
        app.swap_input(child);
        let (reply, late) = Unanswered::late_for_test();
        app.take_back_once(TEXT.to_owned(), || Err(late));
        assert!(app.is_sending(), "leaving waits for it");
        app.swap_input(None);
        let removed = Removed {
            text: TEXT.to_owned(),
            images: Vec::new(),
        };
        reply.send(Ok(Some(removed))).unwrap();
        assert!(app.take_late_answers());
        assert!(app.input_box.is_empty());
        app.swap_input(child);
        assert_eq!(app.input_box.buffer.value(), TEXT);
    }

    /// Or it would be sent twice.
    #[test]
    fn a_message_that_went_out_behind_another_chat_is_no_draft() {
        let mut app = test_app();
        app.persist_input();
        let (reply, late) = Unanswered::late_for_test();
        let sent = Sent {
            text: TEXT.to_owned(),
            pictures: Vec::new(),
            whereabouts: Whereabouts::Here,
            chat: None,
        };
        app.once_taken(Err(late), sent, |_, _: Result<(), String>| {});
        app.swap_input(Some(AgentId::generate()));
        let draft = |app: &App| {
            let kept = app.journal().unwrap().projection();
            kept.draft(None).map(|draft| draft.text().to_owned())
        };
        assert_eq!(draft(&app).as_deref(), Some(TEXT));
        reply.send(Ok(())).unwrap();
        assert!(app.take_late_answers());
        assert_eq!(draft(&app), None);
    }

    #[test]
    fn who_leaves_hears_of_a_queued_message_that_was_taken_back() {
        let mut app = test_app();
        let (_reply, late) = Unanswered::late_for_test();
        app.take_back_once(TEXT.to_owned(), || Err(late));
        app.persist_input();
        let told = app.leave_input().join("\n");
        assert!(told.contains(MAYBE_SENT) && told.contains(TEXT), "{told}");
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
        assert_eq!(typed.text, format!("{TEXT}\nsomething new"));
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
}
