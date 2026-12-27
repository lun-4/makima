//! Where parts of the screen leave what they ask the worker, as they do not know the app. The outbox
//! takes it from there at the next turn of the event loop, and brings back what comes of it.

use std::collections::HashMap;

use makima_lua::{
    Asking, CompleteParams, CompletionEvent, CompletionUpdate, LoginNews, LoginNewsParams,
    SessionCalls, Telling,
};
use serde_json::Value;

use crate::components::arg_completion::Completer;

type Then = Box<dyn FnOnce(Result<Value, String>) + Send>;

pub(super) enum Errand {
    Ask {
        method: &'static str,
        params: Value,
        then: Then,
    },
    Tell(Telling),
    Login {
        login: u64,
        news: flume::Sender<LoginNews>,
        start: Telling,
    },
    Complete {
        completion: u64,
        question: u64,
        updates: flume::Sender<CompletionUpdate>,
        start: Telling,
    },
}

#[derive(Clone)]
pub(crate) struct Desk {
    calls: SessionCalls,
    errands: flume::Sender<Errand>,
}

/// The client's end of a login. Dropping it cancels the login.
pub(crate) struct LoginTalk {
    desk: Desk,
    login: u64,
    news: flume::Receiver<LoginNews>,
}

/// What goes on for as long as somebody listens. Whoever does learns of the end from the channel.
#[derive(Default)]
pub(super) struct Talks {
    logins: HashMap<u64, flume::Sender<LoginNews>>,
    /// With the last question of each.
    completions: HashMap<u64, (u64, flume::Sender<CompletionUpdate>)>,
}

impl Desk {
    pub(super) fn new(session_id: String) -> (Self, flume::Receiver<Errand>) {
        let (errands, left) = flume::unbounded();
        let calls = SessionCalls::new(session_id);
        (Self { calls, errands }, left)
    }

    pub(crate) fn calls(&self) -> &SessionCalls {
        &self.calls
    }

    fn leave(&self, errand: Errand) {
        let _ = self.errands.send(errand);
    }

    pub(crate) fn tell(&self, telling: Telling) {
        self.leave(Errand::Tell(telling));
    }

    /// Closes without an answer once the tab is gone.
    pub(crate) fn request<T: Send + 'static>(
        &self,
        mut asking: Asking<T>,
    ) -> flume::Receiver<Result<T, String>> {
        let (reply, answer) = flume::bounded(1);
        self.leave(Errand::Ask {
            method: asking.method,
            params: asking.params.take(),
            then: Box::new(move |answer| {
                let _ = reply.send(answer.and_then(|answer| asking.read(answer)));
            }),
        });
        answer
    }

    pub(crate) fn start_login(&self) -> LoginTalk {
        let (login, start) = self.calls.start_login();
        let (sender, news) = flume::unbounded();
        self.leave(Errand::Login {
            login,
            news: sender,
            start,
        });
        LoginTalk {
            desk: self.clone(),
            login,
            news,
        }
    }
}

impl Completer for Desk {
    fn ask(&self, question: CompleteParams) -> flume::Receiver<CompletionUpdate> {
        let (sender, updates) = flume::unbounded();
        self.leave(Errand::Complete {
            completion: question.completion,
            question: question.question,
            updates: sender,
            start: self.calls.complete(question),
        });
        updates
    }

    fn tell(&self, completion: u64, event: CompletionEvent) {
        self.leave(Errand::Tell(self.calls.tell_completion(completion, event)));
    }
}

impl LoginTalk {
    /// What the login says next. Closes when the worker is gone.
    pub(crate) fn try_next(&self) -> Result<LoginNews, flume::TryRecvError> {
        self.news.try_recv()
    }

    pub(crate) fn answer(&self, question: u64, answer: String) {
        let calls = &self.desk.calls;
        let answer = calls.answer_login(self.login, question, answer);
        self.desk.tell(answer);
    }
}

impl Drop for LoginTalk {
    fn drop(&mut self) {
        self.desk.tell(self.desk.calls.cancel_login(self.login));
    }
}

impl Talks {
    pub(super) fn begin_login(&mut self, login: u64, news: flume::Sender<LoginNews>) {
        self.logins.insert(login, news);
    }

    pub(super) fn begin_completion(
        &mut self,
        completion: u64,
        question: u64,
        updates: flume::Sender<CompletionUpdate>,
    ) {
        self.completions
            .retain(|_, (_, updates)| !updates.is_disconnected());
        self.completions.insert(completion, (question, updates));
    }

    pub(super) fn login(&mut self, params: LoginNewsParams) {
        let LoginNewsParams {
            session_id: _,
            login,
            news,
        } = params;
        let is_over = news.is_over();
        let reader = self.logins.get(&login);
        if reader.is_some_and(|reader| reader.send(news).is_err() || is_over) {
            self.logins.remove(&login);
        }
    }

    /// Drops the answer to a question that is not the last one.
    pub(super) fn completed(&mut self, update: CompletionUpdate) {
        let (completion, is_finished) = (update.completion, update.finished);
        let asked = self.completions.get(&completion);
        let asked = asked.filter(|(question, _)| *question == update.question);
        if asked.is_some_and(|(_, updates)| updates.send(update).is_err() || is_finished) {
            self.completions.remove(&completion);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const COMPLETION: u64 = 3;

    fn update(question: u64, finished: bool) -> CompletionUpdate {
        CompletionUpdate {
            session_id: String::new(),
            completion: COMPLETION,
            question,
            items: Vec::new(),
            finished,
        }
    }

    #[test]
    fn only_the_last_question_is_answered() {
        let mut talks = Talks::default();
        let [outdated, latest] = [1, 2].map(|question| {
            let (updates, heard) = flume::unbounded();
            talks.begin_completion(COMPLETION, question, updates);
            heard
        });
        talks.completed(update(1, true));
        assert_eq!(outdated.try_recv(), Err(flume::TryRecvError::Disconnected));
        for finished in [false, true] {
            talks.completed(update(2, finished));
            assert_eq!(latest.try_recv(), Ok(update(2, finished)));
        }
        assert_eq!(latest.try_recv(), Err(flume::TryRecvError::Disconnected));
    }

    #[test]
    fn a_login_that_is_over_says_no_more() {
        let mut talks = Talks::default();
        let (sender, news) = flume::unbounded();
        talks.begin_login(COMPLETION, sender);
        talks.login(LoginNewsParams {
            session_id: String::new(),
            login: COMPLETION,
            news: LoginNews::Cancelled,
        });
        assert_eq!(news.try_recv(), Ok(LoginNews::Cancelled));
        assert_eq!(news.try_recv(), Err(flume::TryRecvError::Disconnected));
    }
}
