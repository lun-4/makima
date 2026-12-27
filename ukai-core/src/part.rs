use makima_json::FromJson;

use crate::{
    known::Known,
    out::Out,
    questions::Asker,
    time::Time,
    values::{AskId, Raw, StreamId},
    view::View,
    wire::Failure,
};

/// What a part has at hand while it handles something.
pub(crate) struct Turn<'a> {
    pub(crate) now: Time,
    pub(crate) known: &'a mut Known,
    pub(crate) out: &'a mut Out,
}

/// A state machine of its own. Parts never call each other: what several need is in [`Known`], and
/// [`Core`](crate::Core) passes on the rest. So each can be tested with nothing but a [`Turn`].
pub(crate) trait Part {
    /// [`Known::way`] is another one. Streams on the way before are gone.
    fn moved(&mut self, turn: &mut Turn<'_>);

    /// Whether the stream is one of its own. Nobody else is asked then.
    fn received(&mut self, turn: &mut Turn<'_>, stream: StreamId, bytes: &[u8]) -> bool;

    /// As [`Self::received`]. The stream is gone already.
    fn closed(&mut self, turn: &mut Turn<'_>, stream: StreamId, reason: Option<&str>) -> bool;

    /// Whether `asker` is this part. `ask` is what [`Out::ask`] gave it.
    fn answered(
        &mut self,
        _turn: &mut Turn<'_>,
        _asker: &Asker,
        _ask: AskId,
        _answer: &Result<Raw, Failure>,
    ) -> bool {
        false
    }

    /// The user forgot everything, or begins as another device. Nothing that came from a daemon
    /// counts any more, and [`Self::show`] says so. Streams have to be closed.
    fn forgot(&mut self, _turn: &mut Turn<'_>) {}

    /// When it wants [`Self::late`].
    fn deadline(&self) -> Option<Time>;

    /// The deadline is over. It has another one after this, or none.
    fn late(&mut self, turn: &mut Turn<'_>);

    /// Adds what changed since the last call, as far as one step of the screen can take it. The
    /// rest waits for the next call.
    fn show(&mut self, known: &Known, views: &mut Vec<View>);
}

/// JSON of what always has one: no type in here has keys that are no texts.
pub(crate) fn json(value: &impl serde::Serialize) -> String {
    serde_json::to_string(value).unwrap_or_default()
}

/// Something from the wire. `None`, and a log, for what this version does not understand.
pub(crate) fn read<T: for<'json> FromJson<'json>>(
    out: &mut Out,
    what: &str,
    raw: &Raw,
) -> Option<T> {
    match makima_json::from_str(raw.text()) {
        Ok(value) => Some(value),
        Err(error) => {
            out.log(format!("{what} is unknown: {error}"));
            None
        }
    }
}
