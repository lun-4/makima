//! What a client does with one open session: following its journal, live text, calls, asks, dialogs,
//! sending, the queue, drafts, and what plugins show. Without any I/O, and the same calls at the
//! same times always give the same result.
//!
//! A [`Session`] begins where a worker answers. Whoever holds it brings the bytes there and back, and
//! after each call carries out the [`Effect`]s that [`Out`] has, in their order.
//!
//! - [`Session::connected`] once lines reach a worker, [`Session::hear`] with each line of it, and
//!   [`Session::lost`] when the connection is gone. How to get another one is not known here.
//! - [`Session::look_up`] after everything that happened, [`Session::late`] once
//!   [`Session::deadline`] is there, and [`Session::show`] for what is to be drawn.
//! - Where drafts are kept is up to the holder: [`Composer::take_drafts`] says what changed.

mod action;
mod asks;
mod attention;
mod buffer;
mod calls;
mod commands;
mod compactions;
mod composer;
mod connection;
mod conversations;
mod dialogs;
mod drafts;
mod field;
mod items;
mod journal;
mod lines;
mod live;
mod looks;
mod out;
mod queue;
#[cfg(any(test, feature = "saved"))]
mod saved;
mod session;
mod setup;
#[cfg(any(test, feature = "saved"))]
mod states;
mod surfaces;
mod tasks;
mod time;
mod transcript;
mod values;
pub mod view;
mod wire;
mod writers;

#[cfg(any(test, feature = "saved"))]
pub use self::{
    saved::{Draft, Saved, SavedCall},
    states::Latest,
};

#[cfg(any(test, feature = "test-support"))]
pub use self::journal::answer_models;

#[cfg(test)]
#[path = "../tests/journal/journals.rs"]
mod journals;

pub use self::{
    action::{ComposeAction, DialogAction, PermissionChoice, SessionAction, Written},
    asks::ask_named,
    attention::{Attention, Raised},
    composer::{BETWEEN, Composer, MAIN, MAY_HAVE_ARRIVED, Message, Picture},
    connection::{Call, Connection, Heard, NOT_HERE, Question, notification, refusal_of_unknown},
    conversations::Shown,
    drafts::{Chat, Departed, Drafts, NewDraft, Whereabouts},
    field::{Candidate, Writing},
    items::CallNews,
    journal::ModelCall,
    lines::Lines,
    looks::plain,
    out::{Effect, FieldNews, Go, Notice, Out, Reply, Why, decode},
    queue::Unsettled,
    session::{Around, Cells, NOT_CONNECTED, Screen, Session, Turn, Word},
    time::{Clock, Time},
    transcript::Transcript,
    values::{QuestionId, Raw},
    wire::{Failure, SessionsAsk},
};
