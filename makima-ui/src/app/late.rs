//! What goes on once a worker that was too busy to answer at once has answered.

use makima_lua::Unanswered;
use makima_providers::ImageSource;

use super::{App, Notice};

const WORKER_BUSY: &str = "The session worker is busy. This goes on once it has answered.";
const WORKER_BUSY_KEY: &str = "worker_busy";

/// Tells whether it is over.
type Waiting = Box<dyn FnMut(&mut App) -> bool + Send>;

#[derive(Default)]
pub(super) struct LateAnswers(Vec<Waiting>);

impl App {
    /// Has {then} go on with an answer, now or when it comes.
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
        self.late.0.push(Box::new(move |app| {
            let Some(answer) = late.poll() else {
                return false;
            };
            if let Some(then) = then.take() {
                then(app, answer);
            }
            true
        }));
    }

    /// Goes on with whatever was answered meanwhile, and tells whether
    /// something was. An answer comes before the events that follow from it, so
    /// this runs before each of them is looked at.
    pub(crate) fn take_late_answers(&mut self) -> bool {
        let waiting = std::mem::take(&mut self.late.0);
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

    /// Puts what was sent and then refused back into the input, or shows it
    /// when the user writes something else by now.
    pub(super) fn give_back(&mut self, text: String, images: Vec<ImageSource>, error: &str) {
        if !self.input_box.is_empty() {
            return self.notify(Notice::error(format!(
                "{error}. This was not sent:\n{text}"
            )));
        }
        self.input_box.set_input(text);
        for image in images {
            self.input_box.attach_image(image);
        }
        self.notify(Notice::error(error));
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::test_app;
    use super::*;

    const TEXT: &str = "what was typed";
    const REFUSED: &str = "the agent is gone";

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
    fn what_was_refused_late_is_not_lost() {
        let mut app = test_app();
        app.give_back(TEXT.to_owned(), Vec::new(), REFUSED);
        assert_eq!(app.input_box.buffer.value(), TEXT);

        app.input_box.set_input("something new".into());
        app.give_back(TEXT.to_owned(), Vec::new(), REFUSED);
        assert_eq!(app.input_box.buffer.value(), "something new");
        let notice = app.last_notice().unwrap();
        assert!(notice.contains(REFUSED) && notice.contains(TEXT));
    }
}
