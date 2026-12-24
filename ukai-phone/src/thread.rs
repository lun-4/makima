use crate::api::{CoreError, PermissionChoice};

/// A thread that is open.
#[derive(uniffi::Object)]
pub struct ThreadHandle {}

#[uniffi::export]
impl ThreadHandle {
    /// Sends a message. [`ThreadListener::sent`](crate::api::ThreadListener::sent) tells with this
    /// id what came of it.
    pub fn send(&self, _text: String) -> u64 {
        0
    }

    /// Stops the turn.
    pub fn cancel(&self) {}

    /// Nobody looks at it any more. What was sent still goes out.
    pub fn close(&self) {}

    pub fn answer_permission(&self, _ask: String, _choice: PermissionChoice) {}

    /// With what was chosen or written for each question. Without answers it is dismissed.
    pub fn answer_question(&self, _ask: String, _answers: Option<Vec<Vec<String>>>) {}

    pub fn answer_other(&self, _ask: String) {}

    /// All that a call shows, as plain text.
    pub async fn tool_body(&self, _call: String) -> Result<String, CoreError> {
        Err(CoreError::NotConnected)
    }
}
