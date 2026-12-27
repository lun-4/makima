//! What a session's client gets of the lines as they are. It follows its messages and the queue by
//! them, with requests of its own over the connection that all sessions of the worker share.

use makima_protocol::method::{SESSION_ADMITTED, SESSION_CANCELLED, SESSION_INPUT, SHELL_NEWS};
use makima_protocol::rpc::RequestId;

/// Each subscription has the ids up to the next multiple. Those below the first one are of the
/// connection itself.
const IDS_EACH: u64 = 1 << 32;
const PASSED: [&str; 4] = [
    SESSION_ADMITTED,
    SESSION_CANCELLED,
    SESSION_INPUT,
    SHELL_NEWS,
];

pub enum Passed {
    /// Without its end.
    Line(String),
    /// Whatever the worker was asked is void.
    Lost,
    /// It is there again, over the connection with this number.
    Back(u64),
}

/// The last id before those of {subscription}.
pub(super) fn ids_after(subscription: u64) -> i64 {
    i64::try_from(subscription.saturating_mul(IDS_EACH)).unwrap_or(i64::MAX)
}

/// The subscription whose client asked this.
pub(super) fn asked_by(id: &RequestId) -> Option<u64> {
    let RequestId::Number(id) = id else {
        return None;
    };
    let subscription = u64::try_from(*id).ok()? / IDS_EACH;
    (subscription > 0).then_some(subscription)
}

pub(super) fn is_passed(method: &str) -> bool {
    PASSED.contains(&method)
}
