//! How long a frontend waits for its worker: hardly at all.
//!
//! The thread that asks also draws and reads the keyboard. So whatever it can
//! ask answers with a [`Result<T, Unanswered<T>>`], and nothing here waits
//! without a limit.

use std::fmt;
use std::time::Duration;

use flume::{Receiver, RecvTimeoutError, TryRecvError};

/// A worker answers within a few milliseconds. One that does not is busy. The
/// machine that runs this crate's tests may be, which is not what they are about.
pub(super) const PATIENCE: Duration = match cfg!(test) {
    true => Duration::from_secs(60),
    false => Duration::from_millis(100),
};

/// Why there is no answer.
pub enum Unanswered<T> {
    Refused(String),
    /// The worker is busy. It has the question, and answers later.
    Late(Late<T>),
}

/// An answer that is still to come.
pub struct Late<T>(Box<dyn FnMut() -> Option<Result<T, String>> + Send>);

impl<T> Late<T> {
    /// `None` while there is no answer. It is there before any event that the
    /// worker sent after it. Ask until it is, and not again.
    pub fn poll(&mut self) -> Option<Result<T, String>> {
        (self.0)()
    }
}

#[cfg(debug_assertions)]
impl<T: Send + 'static> Unanswered<T> {
    /// What a busy worker leaves behind, and where its answer goes.
    pub fn late_for_test() -> (flume::Sender<Result<T, String>>, Self) {
        let (reply, answer) = flume::bounded(1);
        let late = Late(Box::new(move || answer.try_recv().ok()));
        (reply, Self::Late(late))
    }
}

impl<T> From<String> for Unanswered<T> {
    fn from(error: String) -> Self {
        Self::Refused(error)
    }
}

impl<T> fmt::Debug for Unanswered<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Refused(error) => write!(formatter, "Refused({error:?})"),
            Self::Late(_) => formatter.write_str("Late"),
        }
    }
}

/// Two answers that are still to come may differ.
impl<T> PartialEq for Unanswered<T> {
    fn eq(&self, other: &Self) -> bool {
        matches!((self, other), (Self::Refused(one), Self::Refused(two)) if one == two)
    }
}

/// Takes what {answer} brings within {limit} as {read} tells. {gone} is for a
/// worker that ends without an answer.
pub(super) fn wait<R: Send + 'static, T>(
    answer: Receiver<R>,
    limit: Duration,
    read: impl Fn(R) -> Result<T, String> + Send + 'static,
    gone: impl Fn() -> Result<T, String> + Send + 'static,
) -> Result<T, Unanswered<T>> {
    match answer.recv_timeout(limit) {
        Ok(value) => read(value).map_err(Unanswered::Refused),
        Err(RecvTimeoutError::Disconnected) => gone().map_err(Unanswered::Refused),
        Err(RecvTimeoutError::Timeout) => {
            Err(Unanswered::Late(Late(Box::new(move || {
                match answer.try_recv() {
                    Ok(value) => Some(read(value)),
                    Err(TryRecvError::Empty) => None,
                    Err(TryRecvError::Disconnected) => Some(gone()),
                }
            }))))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const GONE: &str = "gone";

    fn asked() -> (flume::Sender<u8>, Result<u8, Unanswered<u8>>) {
        let (reply, answer) = flume::bounded(1);
        let limit = Duration::from_millis(1);
        (reply, wait(answer, limit, Ok, || Err(GONE.into())))
    }

    #[test]
    fn an_answer_that_takes_longer_comes_later() {
        let (reply, unanswered) = asked();
        let Err(Unanswered::Late(mut late)) = unanswered else {
            panic!("nobody answered yet");
        };
        assert_eq!(late.poll(), None);
        reply.send(7).unwrap();
        assert_eq!(late.poll(), Some(Ok(7)));
    }

    #[test]
    fn a_worker_that_ends_without_an_answer_is_gone() {
        let (reply, unanswered) = asked();
        let Err(Unanswered::Late(mut late)) = unanswered else {
            panic!("nobody answered yet");
        };
        drop(reply);
        assert_eq!(late.poll(), Some(Err(GONE.into())));
    }
}
