//! What the daemon that answers tells: machines, projects and threads, and whether it can be
//! reached at all.
//!
//! ```text
//! Out, Refused                 nothing is tried
//! Resting -- its pause is over, Awake --> Greeting -- the lists are here --> Up
//!    ^                                       |                               |
//!    +--------- Closed, no life within 4 s after Awake ----------------------+
//! ```

use std::time::Duration;

use ukai_protocol::{EVENT, NodeInfo, REFUSED_CODE, Welcome};

use crate::{
    connection::{Call, Connection, Heard},
    input::Start,
    known::Known,
    part::{Part, Turn, read},
    questions::BROKEN,
    ticket::Ticket,
    time::{Pauses, Time},
    values::{Raw, StreamId},
    view::{Contact, Machine, View},
    wire::{DIRECTORY_CHANGED, Failure, LIST_NODES, News},
};

/// How long a connection may take to show that it is alive after the device woke up.
const ALIVE_LIMIT: Duration = Duration::from_secs(4);
const NO_ANSWER: &str = "Your machine does not answer";
const NEWS: &str = "an event of the daemon";
const NODES: &str = "the list of machines";

/// What an answer is about.
enum About {
    Nodes,
}

/// A list of the daemon. Changes that come while it is asked for are seen by asking once more.
#[derive(Default)]
struct List {
    is_asked: bool,
    is_stale: bool,
}

impl List {
    /// Whether to ask now.
    fn wanted(&mut self) -> bool {
        self.is_stale = self.is_asked;
        !std::mem::replace(&mut self.is_asked, true)
    }

    /// Whether to ask again.
    fn answered(&mut self) -> bool {
        self.is_asked = false;
        std::mem::take(&mut self.is_stale)
    }
}

pub(crate) struct Daemon {
    is_awake: bool,
    contact: Contact,
    connection: Option<Connection<About>>,
    nodes: List,
    pauses: Pauses,
    try_at: Option<Time>,
    alive_by: Option<Time>,
    has_new_contact: bool,
    has_new_machines: bool,
}

impl Daemon {
    pub(crate) fn new(start: &Start, known: &Known) -> Self {
        let contact = if known.is_served || known.stored.device.is_some() {
            Contact::Connecting
        } else {
            let ticket = Ticket::find(&start.text, start.screen.needs_relay);
            Contact::Out {
                has_ticket: ticket.is_ok(),
                problem: None,
            }
        };
        Self {
            is_awake: false,
            contact,
            connection: None,
            nodes: List::default(),
            pauses: Pauses::default(),
            try_at: None,
            alive_by: None,
            has_new_contact: true,
            has_new_machines: false,
        }
    }

    pub(crate) fn awake(&mut self, turn: &mut Turn<'_>) {
        self.is_awake = true;
        if self.connection.is_some() {
            self.alive_by.get_or_insert(turn.now.after(ALIVE_LIMIT));
            self.list_nodes(turn);
        } else {
            self.connect(turn);
        }
    }

    pub(crate) fn asleep(&mut self, turn: &mut Turn<'_>) {
        self.is_awake = false;
        self.hang_up(turn);
        self.try_at = None;
        if !self.is_over() {
            self.set_contact(Contact::Connecting);
        }
    }

    /// Whether only the user can change something.
    fn is_over(&self) -> bool {
        matches!(self.contact, Contact::Out { .. } | Contact::Refused { .. })
    }

    fn set_contact(&mut self, contact: Contact) {
        self.has_new_contact |= self.contact != contact;
        self.contact = contact;
    }

    fn connect(&mut self, turn: &mut Turn<'_>) {
        self.try_at = None;
        if self.is_over() {
            return;
        }
        if let Ok(via) = turn.known.way {
            self.nodes = List::default();
            self.connection = Some(Connection::open(turn, via));
        }
    }

    fn hang_up(&mut self, turn: &mut Turn<'_>) {
        self.alive_by = None;
        if let Some(connection) = self.connection.take() {
            turn.out.close(connection.stream);
        }
    }

    fn lost(&mut self, turn: &mut Turn<'_>, reason: String) {
        self.hang_up(turn);
        let since = match self.contact {
            Contact::Lost { since, .. } => since,
            _ => turn.now,
        };
        self.set_contact(Contact::Lost { since, reason });
        self.try_at = Some(turn.now.after(self.pauses.next()));
    }

    fn list_nodes(&mut self, turn: &mut Turn<'_>) {
        if let Some(connection) = &mut self.connection
            && self.nodes.wanted()
        {
            let call = Call::without_params(LIST_NODES);
            connection.ask(turn, &call, About::Nodes);
        }
    }

    fn hear(&mut self, turn: &mut Turn<'_>, heard: Heard<About>) {
        match heard {
            Heard::Welcome(welcome) => self.welcomed(turn, welcome),
            Heard::TurnedAway(error) => self.turned_away(turn, error),
            Heard::Notice { method, params } if method == EVENT => {
                let news = read::<News>(turn.out, NEWS, &params);
                if news.is_some_and(|news| news.kind == DIRECTORY_CHANGED) {
                    self.list_nodes(turn);
                }
            }
            Heard::Notice { .. } => {}
            Heard::Answer { about, answer } => self.answered(turn, &about, answer),
        }
    }

    fn welcomed(&mut self, turn: &mut Turn<'_>, welcome: Welcome) {
        if let Some(token) = welcome.device_token {
            turn.known.stored.token = Some(token);
        }
        turn.known.code = None;
        turn.known.answering = Some(welcome.node);
        self.list_nodes(turn);
    }

    fn turned_away(&mut self, turn: &mut Turn<'_>, error: Failure) {
        let had_code = turn.known.code.take().is_some();
        // A code that somebody used already is no reason to give up a token that still works.
        if had_code && turn.known.stored.token.is_some() {
            self.hang_up(turn);
            self.connect(turn);
        } else if error.code == REFUSED_CODE {
            self.hang_up(turn);
            turn.known.stored.token = None;
            self.set_contact(Contact::Refused {
                reason: error.message,
            });
        } else {
            self.lost(turn, error.message);
        }
    }

    fn answered(&mut self, turn: &mut Turn<'_>, about: &About, answer: Result<Raw, Failure>) {
        let answer = match answer {
            Ok(answer) => answer,
            // What is shown stays, unless there is nothing yet.
            Err(error) if matches!(self.contact, Contact::Connected { .. }) => {
                turn.out.log(format!("a list failed: {}", error.message));
                Raw::default()
            }
            Err(error) => return self.lost(turn, error.message),
        };
        match about {
            About::Nodes => {
                if let Some(nodes) =
                    read::<Option<Vec<NodeInfo>>>(turn.out, NODES, &answer).flatten()
                {
                    self.has_new_machines |= turn.known.nodes != nodes;
                    turn.known.nodes = nodes;
                }
                if self.nodes.answered() {
                    self.list_nodes(turn);
                }
            }
        }
        self.pauses.worked();
        self.set_contact(Contact::Connected {
            machine: turn.known.answering.clone().unwrap_or_default(),
            is_direct: turn.known.is_served,
        });
    }

    fn is_mine(&self, stream: StreamId) -> bool {
        let connection = self.connection.as_ref();
        connection.is_some_and(|connection| connection.stream == stream)
    }
}

impl Part for Daemon {
    fn moved(&mut self, turn: &mut Turn<'_>) {
        self.connection = None;
        if !self.is_awake || self.is_over() {
            return;
        }
        match turn.known.way.clone() {
            Ok(_) => self.connect(turn),
            Err(reason) => self.lost(turn, reason),
        }
    }

    fn received(&mut self, turn: &mut Turn<'_>, stream: StreamId, bytes: &[u8]) -> bool {
        let Some(connection) = self.connection.as_mut().filter(|it| it.stream == stream) else {
            return false;
        };
        self.alive_by = None;
        for heard in connection.received(turn, bytes) {
            self.hear(turn, heard);
            if !self.is_mine(stream) {
                break;
            }
        }
        true
    }

    fn closed(&mut self, turn: &mut Turn<'_>, stream: StreamId, reason: Option<&str>) -> bool {
        let is_mine = self.is_mine(stream);
        if is_mine {
            self.connection = None;
            self.lost(turn, reason.unwrap_or(BROKEN).to_owned());
        }
        is_mine
    }

    fn deadline(&self) -> Option<Time> {
        self.try_at.into_iter().chain(self.alive_by).min()
    }

    fn late(&mut self, turn: &mut Turn<'_>) {
        if self.alive_by.is_some_and(|at| at <= turn.now) {
            let name = turn.known.answering.as_deref();
            let name = name.and_then(|id| turn.known.machine_name(id));
            let reason = match name {
                Some(name) => format!("{name} does not answer"),
                None => NO_ANSWER.to_owned(),
            };
            self.lost(turn, reason);
        } else {
            self.connect(turn);
        }
    }

    fn show(&mut self, known: &Known, views: &mut Vec<View>) {
        if std::mem::take(&mut self.has_new_contact) {
            views.push(View::Contact(self.contact.clone()));
        }
        if std::mem::take(&mut self.has_new_machines) {
            let machines = known.nodes.iter().map(|node| Machine {
                id: node.id.clone(),
                name: node.name.clone(),
                is_online: node.online,
                is_client: node.client_only,
                answers: node.this,
                is_this_device: known.node.as_ref() == Some(&node.id),
            });
            views.push(View::Machines(machines.collect()));
        }
    }
}
