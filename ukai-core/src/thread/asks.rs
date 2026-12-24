//! What the agents ask, and the answers.
//!
//! ```text
//! asked --> Open -- answered here --> Answered -- asked again after a lost link --> the same answer
//!            |                            +-- Ready, and not asked again --> gone
//!            +-- ANSWERED by another client --> gone, with a notice
//!            +-- ASK_WITHDRAWN --> gone
//! ```
//!
//! Every link has requests of its own, and an ask keeps its key over them. While the link is gone,
//! asks stay on screen and can be answered: the answer goes out when the worker asks again. What it
//! does not ask again was settled meanwhile: a `SESSION_SYNC` behind the subscription is answered
//! when all of them are here. An ask that comes again keeps its place. The first answer counts.
