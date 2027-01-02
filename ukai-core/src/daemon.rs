//! What the daemon that answers tells: machines, projects and threads, and whether it can be
//! reached at all.
//!
//! ```text
//! Out, Refused                 nothing is tried
//! Resting -- its pause is over, Awake --> Greeting -- the lists are here --> Up
//!    ^                                       |                               |
//!    +--------- Closed, no life within 4 s after Awake ----------------------+
//! ```

use std::{collections::BTreeMap, time::Duration};

use ukai_protocol::{EVENT, REFUSED_CODE, login_of};

use makima_client::{Call, Failure, Raw, Time};

use crate::{
    connection::{Connection, Heard, Pushes},
    known::Known,
    part::{Part, Turn, read},
    questions::BROKEN,
    time::Pauses,
    values::StreamId,
    view::{Contact, Copying, Machine, Notice, Project, Thread, View},
    wire::{
        CopyState, END_LOGIN, EndLoginOf, LIST_NODES, LIST_PROJECTS, LIST_THREADS, News, Node,
        ProjectInfo, ThreadInfo, Welcome,
    },
};

/// How long a connection may take to show that it is alive after the device woke up.
const ALIVE_LIMIT: Duration = Duration::from_secs(4);
/// How long the daemon may take to end the login of a browser that forgets its token.
const LOG_OUT_LIMIT: Duration = Duration::from_secs(10);
const NEWS: &str = "an event of the daemon";
const NOT_REACHED: &str = "The daemon was not reached, so it still lets this browser in";
const NOT_CONFIRMED: &str =
    "The daemon did not say that it ended the login, so it may still let this browser in";

/// What a request is about.
#[derive(Clone, Copy)]
enum Asked {
    List(About),
    LogOut,
}

/// A list.
#[derive(Clone, Copy)]
enum About {
    Nodes,
    Projects,
    Threads,
}

impl About {
    const ALL: [Self; 3] = [Self::Nodes, Self::Projects, Self::Threads];
    const METHODS: [&str; 3] = [LIST_NODES, LIST_PROJECTS, LIST_THREADS];
}

/// A list of the daemon. Changes that come while it is asked for are seen by asking once more.
#[derive(Default)]
struct List {
    is_asked: bool,
    is_stale: bool,
    /// This connection answered it.
    is_here: bool,
    /// It has something that was not shown yet.
    is_new: bool,
}

impl List {
    /// On a new connection.
    fn begin(&mut self) {
        *self = Self {
            is_new: self.is_new,
            ..Self::default()
        };
    }

    /// Whether to ask now.
    fn wanted(&mut self) -> bool {
        self.is_stale = self.is_asked;
        !std::mem::replace(&mut self.is_asked, true)
    }

    /// Whether to ask again.
    fn answered(&mut self) -> bool {
        self.is_asked = false;
        self.is_here = true;
        std::mem::take(&mut self.is_stale)
    }
}

struct LoggingOut {
    connection: Connection<Asked>,
    by: Time,
    /// Its id, as the daemon lists it.
    login: String,
}

pub(crate) struct Daemon {
    is_awake: bool,
    contact: Contact,
    shown_contact: Option<Contact>,
    connection: Option<Connection<Asked>>,
    /// Of a browser that forgot its token, until the daemon ended the login of it.
    logging_out: Option<LoggingOut>,
    /// In the order of [`About`].
    lists: [List; About::ALL.len()],
    /// How many bytes of how many came so far, by project and machine.
    copies: BTreeMap<(String, String), (u64, u64)>,
    warning: Option<String>,
    shown_warning: Option<String>,
    pauses: Pauses,
    try_at: Option<Time>,
    alive_by: Option<Time>,
}

impl Daemon {
    pub(crate) fn new() -> Self {
        Self {
            is_awake: false,
            contact: Contact::Connecting,
            shown_contact: None,
            connection: None,
            logging_out: None,
            lists: Default::default(),
            copies: BTreeMap::new(),
            warning: None,
            shown_warning: None,
            pauses: Pauses::default(),
            try_at: None,
            alive_by: None,
        }
    }

    pub(crate) fn awake(&mut self, turn: &mut Turn<'_>) {
        self.is_awake = true;
        if self.connection.is_some() {
            self.alive_by.get_or_insert(turn.now.after(ALIVE_LIMIT));
            // Before that, the answer to something else is on its way.
            if self.lists[About::Nodes as usize].is_here {
                self.list(turn, About::Nodes);
            }
        } else {
            self.connect(turn);
        }
    }

    /// There is another token, so it does not count that the last one was refused.
    pub(crate) fn let_in(&mut self, turn: &mut Turn<'_>) {
        if self.is_over() {
            self.contact = Contact::Connecting;
        }
        if self.is_awake && self.connection.is_none() {
            self.connect(turn);
        }
    }

    pub(crate) fn asleep(&mut self, turn: &mut Turn<'_>) {
        self.is_awake = false;
        self.hang_up(turn);
        self.try_at = None;
        if !self.is_over() {
            self.contact = Contact::Connecting;
        }
    }

    /// Whether only the user can change something.
    fn is_over(&self) -> bool {
        matches!(self.contact, Contact::Refused { .. })
    }

    /// For a browser that the daemon served and that forgets its token now. Its connection stays
    /// until the daemon answers, and then the daemon hangs up.
    pub(crate) fn log_out(&mut self, turn: &mut Turn<'_>) {
        let Some(token) = turn
            .known
            .stored
            .token
            .as_deref()
            .filter(|_| turn.known.is_served)
        else {
            return;
        };
        let login = login_of(token);
        let welcomed = self.connection.take_if(|it| it.is_welcomed());
        let Some(mut connection) = welcomed else {
            return still_let_in(turn, NOT_REACHED, &login);
        };
        let call = Call::new(END_LOGIN, &EndLoginOf { login: None });
        connection.ask(turn, &call, Asked::LogOut);
        let by = turn.now.after(LOG_OUT_LIMIT);
        self.logging_out = Some(LoggingOut {
            connection,
            by,
            login,
        });
    }

    /// The login of a browser that forgot its token ended, or not.
    fn logged_out(&mut self, turn: &mut Turn<'_>, answer: Result<(), String>) {
        let Some(LoggingOut {
            connection, login, ..
        }) = self.logging_out.take()
        else {
            return;
        };
        turn.out.close(connection.stream);
        if let Err(why) = answer {
            still_let_in(turn, &why, &login);
        }
    }

    fn hear_logging_out(&mut self, turn: &mut Turn<'_>, heard: Heard<Asked>) {
        if let Heard::Answer {
            about: Asked::LogOut,
            answer,
        } = heard
        {
            let answer = answer.map(drop).map_err(|failure| {
                format!(
                    "The daemon did not end the login ({}), so it still lets this browser in",
                    failure.message
                )
            });
            self.logged_out(turn, answer);
        }
    }

    fn connect(&mut self, turn: &mut Turn<'_>) {
        self.try_at = None;
        if self.is_over() {
            return;
        }
        turn.known.has_threads = false;
        if let Ok(via) = turn.known.way {
            self.lists.iter_mut().for_each(List::begin);
            self.connection = Some(Connection::open(turn, via, Pushes::Shown));
        }
    }

    fn hang_up(&mut self, turn: &mut Turn<'_>) {
        self.alive_by = None;
        turn.known.has_threads = false;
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
        self.contact = Contact::Lost { since, reason };
        // Without a way, the network part pauses and tries.
        self.try_at = match turn.known.way {
            Ok(_) => Some(turn.now.after(self.pauses.next())),
            Err(_) => None,
        };
    }

    fn list(&mut self, turn: &mut Turn<'_>, about: About) {
        if let Some(connection) = &mut self.connection
            && self.lists[about as usize].wanted()
        {
            let call = Call::without_params(About::METHODS[about as usize]);
            connection.ask(turn, &call, Asked::List(about));
        }
    }

    fn list_all(&mut self, turn: &mut Turn<'_>) {
        for about in About::ALL {
            self.list(turn, about);
        }
    }

    fn hear(&mut self, turn: &mut Turn<'_>, heard: Heard<Asked>) {
        match heard {
            Heard::Welcome(welcome) => self.welcomed(turn, welcome),
            Heard::TurnedAway(error) => self.turned_away(turn, error),
            Heard::Notice { method, params } if method == EVENT => {
                if let Some(news) = read(turn.out, NEWS, &params) {
                    self.hear_news(turn, news);
                }
            }
            Heard::Notice { .. } => {}
            Heard::Question(question) => {
                if let Some(connection) = &self.connection {
                    connection.refuse_unknown(turn, &question.id);
                }
            }
            Heard::Answer {
                about: Asked::List(about),
                answer,
            } => self.answered(turn, about, answer),
            Heard::Answer {
                about: Asked::LogOut,
                ..
            } => {}
        }
    }

    fn hear_news(&mut self, turn: &mut Turn<'_>, news: News) {
        match news {
            // The folder of a thread may be gone, or back.
            News::DirectoryChanged => self.list_all(turn),
            // So it is told that the folder of a project is gone, or back.
            News::ThreadsChanged => {
                self.list(turn, About::Threads);
                self.list(turn, About::Projects);
            }
            News::RestartNeeded { message } => self.warning = Some(message),
            News::Push {
                title,
                body,
                thread,
            } => {
                let thread = thread.map(|started| started.thread);
                let open = &turn.known.open_threads;
                if !thread.as_ref().is_some_and(|it| open.contains(it)) {
                    let text = match body.filter(|body| !body.is_empty()) {
                        Some(body) => format!("{title}: {body}"),
                        None => title,
                    };
                    turn.out.news(text, thread);
                }
            }
            News::Transfer {
                project,
                machine,
                state,
            } => {
                let copy = (project, machine);
                if let CopyState::Copying { bytes, total } = state {
                    self.copies.insert(copy, (bytes, total));
                } else {
                    self.copies.remove(&copy);
                    if let CopyState::Failed { message } = state {
                        let text = format!("The copy failed: {message}");
                        turn.out.notice(text, true);
                    }
                    self.list(turn, About::Projects);
                }
                self.tell_copies(turn.known);
            }
            News::Unknown => {}
        }
    }

    fn tell_copies(&mut self, known: &mut Known) {
        for project in &mut known.projects {
            let copies = self.copies.iter();
            let copies = copies.filter(|((of, _), _)| *of == project.id);
            let copying = copies.map(|((_, machine), (bytes, total))| Copying {
                machine: machine.clone(),
                bytes: *bytes,
                total: *total,
            });
            let copying: Vec<Copying> = copying.collect();
            self.lists[About::Projects as usize].is_new |= project.copying != copying;
            project.copying = copying;
        }
    }

    fn welcomed(&mut self, turn: &mut Turn<'_>, welcome: Welcome) {
        if let Some(token) = welcome.device_token {
            turn.known.stored.token = Some(token);
        }
        turn.known.code = None;
        turn.known.answering = Some(welcome.node);
        // The daemon tells again what still holds.
        self.warning = None;
        self.copies.clear();
        self.tell_copies(turn.known);
        self.list_all(turn);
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
            self.contact = Contact::Refused {
                reason: error.message,
            };
        } else {
            self.lost(turn, error.message);
        }
    }

    fn answered(&mut self, turn: &mut Turn<'_>, about: About, answer: Result<Raw, Failure>) {
        match answer {
            Ok(answer) => self.learn(turn, about, &answer),
            // What is shown stays, unless there is nothing yet.
            Err(error) if matches!(self.contact, Contact::Connected { .. }) => {
                turn.out.log(format!("a list failed: {}", error.message));
            }
            Err(error) => return self.lost(turn, error.message),
        }
        if self.lists[about as usize].answered() {
            self.list(turn, about);
        }
        if self.lists.iter().all(|list| list.is_here) {
            self.pauses.worked();
            self.contact = Contact::Connected {
                machine: turn.known.answering.clone().unwrap_or_default(),
                is_direct: turn.known.is_direct,
            };
        }
    }

    fn learn(&mut self, turn: &mut Turn<'_>, about: About, answer: &Raw) {
        let Turn { known, out, .. } = turn;
        let is_new = &mut self.lists[about as usize].is_new;
        match about {
            About::Nodes => {
                if let Some(nodes) = read::<Vec<Node>>(out, LIST_NODES, answer) {
                    *is_new |= known.nodes != nodes;
                    known.nodes = nodes;
                    known.learn_machines();
                }
            }
            About::Projects => {
                if let Some(projects) = read::<Vec<ProjectInfo>>(out, LIST_PROJECTS, answer) {
                    let projects = projects.into_iter().map(Project::from).collect();
                    let before = std::mem::replace(&mut known.projects, projects);
                    self.tell_copies(known);
                    self.lists[about as usize].is_new |= known.projects != before;
                }
            }
            About::Threads => {
                if let Some(threads) = read::<Vec<ThreadInfo>>(out, LIST_THREADS, answer) {
                    let threads: Vec<Thread> = threads.into_iter().map(Thread::from).collect();
                    *is_new |= known.threads != threads;
                    known.threads = threads;
                    known.has_threads = true;
                }
            }
        }
    }

    fn is_mine(&self, stream: StreamId) -> bool {
        let connection = self.connection.as_ref();
        connection.is_some_and(|connection| connection.stream == stream)
    }
}

/// A notice that {login} of this browser counts on the daemon, as {why} says.
///
/// It stays, as the page forgot the token and cannot tell the login again.
fn still_let_in(turn: &mut Turn<'_>, why: &str, login: &str) {
    let text = format!(
        "{why}. End its login there with makima ukai web --log-out {login}, or the logins of \
         all browsers with makima ukai web --log-out."
    );
    turn.out.tell(Notice {
        text,
        is_error: true,
        thread: None,
        is_kept: true,
    });
}

impl Part for Daemon {
    fn moved(&mut self, turn: &mut Turn<'_>) {
        self.connection = None;
        self.alive_by = None;
        if !self.is_awake || self.is_over() || turn.known.standing.is_some() {
            return;
        }
        match turn.known.way.clone() {
            Ok(_) => self.connect(turn),
            Err(reason) => self.lost(turn, reason),
        }
    }

    fn forgot(&mut self, turn: &mut Turn<'_>) {
        self.hang_up(turn);
        self.try_at = None;
        self.pauses.worked();
        self.contact = Contact::Connecting;
        self.warning = None;
        self.copies.clear();
        let known = &mut turn.known;
        let had_any = [
            !known.nodes.is_empty(),
            !known.projects.is_empty(),
            !known.threads.is_empty(),
        ];
        for (list, had_any) in self.lists.iter_mut().zip(had_any) {
            list.is_new |= had_any;
        }
        known.nodes.clear();
        known.projects.clear();
        known.threads.clear();
        turn.known.answering = None;
    }

    fn received(&mut self, turn: &mut Turn<'_>, stream: StreamId, bytes: &[u8]) -> bool {
        if let Some(logging_out) = &mut self.logging_out
            && logging_out.connection.stream == stream
        {
            for heard in logging_out.connection.received(turn, bytes) {
                self.hear_logging_out(turn, heard);
            }
            return true;
        }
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
        if let Some(logging_out) = self
            .logging_out
            .take_if(|it| it.connection.stream == stream)
        {
            still_let_in(turn, NOT_CONFIRMED, &logging_out.login);
            return true;
        }
        let is_mine = self.is_mine(stream);
        if is_mine {
            self.connection = None;
            self.lost(turn, reason.unwrap_or(BROKEN).to_owned());
        }
        is_mine
    }

    fn deadline(&self) -> Option<Time> {
        let logging_out = self.logging_out.as_ref().map(|it| it.by);
        let deadlines = [self.try_at, self.alive_by, logging_out];
        deadlines.into_iter().flatten().min()
    }

    fn late(&mut self, turn: &mut Turn<'_>) {
        let now = turn.now;
        let is_over = |at: Option<Time>| at.is_some_and(|at| at <= now);
        if is_over(self.logging_out.as_ref().map(|it| it.by)) {
            self.logged_out(turn, Err(NOT_CONFIRMED.to_owned()));
        }
        if is_over(self.alive_by) {
            let reason = turn.known.silence_of(turn.known.answering.as_deref());
            self.lost(turn, reason);
        } else if is_over(self.try_at) {
            self.connect(turn);
        }
    }

    fn show(&mut self, known: &Known, views: &mut Vec<View>) {
        let mut contact = known.standing.as_ref().unwrap_or(&self.contact).clone();
        if let Contact::Connected { is_direct, .. } = &mut contact {
            *is_direct = known.is_direct;
        }
        if self.shown_contact.as_ref() != Some(&contact) {
            views.push(View::Contact(contact.clone()));
            self.shown_contact = Some(contact);
        }
        let is_new = self
            .lists
            .each_mut()
            .map(|list| std::mem::take(&mut list.is_new));
        let [has_new_machines, has_new_projects, has_new_threads] = is_new;
        if has_new_machines {
            let machines = known.nodes.iter().map(|node| Machine {
                id: node.id.clone(),
                name: node.name.clone(),
                is_online: node.is_online,
                is_client: node.is_client,
                answers: node.is_this,
                is_this_device: known.node.as_ref() == Some(&node.id),
                problem: node.problem.clone(),
            });
            views.push(View::Machines(machines.collect()));
        }
        if has_new_projects {
            views.push(View::Projects(known.projects.clone()));
        }
        if has_new_threads {
            views.push(View::Threads(known.threads.clone()));
        }
        if self.shown_warning != self.warning {
            views.push(View::Warning(self.warning.clone()));
            self.shown_warning.clone_from(&self.warning);
        }
    }
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;
    use crate::{out::Out, replay::Replay, stored::Stored, wire::Started};

    const TITLE: &str = "A thread is done";
    const THREAD: &str = "a thread";
    const PROJECT: &str = "a project";
    const MACHINE: &str = "laptop";
    const REASON: &str = "the disk is full";

    fn hear(known: &mut Known, news: impl IntoIterator<Item = News>) -> (Daemon, Out) {
        let (mut daemon, mut out) = (Daemon::new(), Out::default());
        for news in news {
            let now = Time::default();
            let (known, out) = (&mut *known, &mut out);
            daemon.hear_news(&mut Turn { now, known, out }, news);
        }
        (daemon, out)
    }

    fn known() -> Known {
        let mut known = Known::new(&Replay::start(""), Stored::default());
        known.projects = vec![Project {
            id: PROJECT.to_owned(),
            name: PROJECT.to_owned(),
            machine: String::new(),
            path: String::new(),
            copies: Vec::new(),
            copying: Vec::new(),
            missing: Vec::new(),
        }];
        known
    }

    #[test_case(Some("fix it"), None, Some("A thread is done: fix it") ; "with_a_body")]
    #[test_case(Some(""), None, Some(TITLE) ; "with_an_empty_body")]
    #[test_case(None, Some("another"), Some(TITLE) ; "over_another_thread")]
    #[test_case(None, Some(THREAD), None ; "over_the_thread_itself")]
    fn news_are_told(body: Option<&str>, open: Option<&str>, expected: Option<&str>) {
        let mut known = known();
        known.open_threads.extend(open.map(str::to_owned));
        let push = News::Push {
            title: TITLE.to_owned(),
            body: body.map(str::to_owned),
            thread: Some(Started {
                thread: THREAD.to_owned(),
            }),
        };
        let told = hear(&mut known, [push]).1.take_notices();
        assert_eq!(told.first().map(|it| it.text.as_str()), expected);
        assert!(told.iter().all(|it| it.thread.as_deref() == Some(THREAD)));
    }

    fn transfer(state: CopyState) -> News {
        News::Transfer {
            project: PROJECT.to_owned(),
            machine: MACHINE.to_owned(),
            state,
        }
    }

    #[test]
    fn a_copy_shows_until_it_is_over() {
        let copying = |bytes| transfer(CopyState::Copying { bytes, total: 9 });
        let mut known = known();
        hear(&mut known, [copying(1), copying(2)]);
        let expected = Copying {
            machine: MACHINE.to_owned(),
            bytes: 2,
            total: 9,
        };
        assert_eq!(known.projects[0].copying, [expected]);
        let message = REASON.to_owned();
        let failed = transfer(CopyState::Failed { message });
        let (_, mut out) = hear(&mut known, [copying(3), failed]);
        assert!(known.projects[0].copying.is_empty());
        assert!(out.take_notices()[0].text.ends_with(REASON));
    }

    #[test]
    fn nothing_is_left_of_what_is_forgotten() {
        let mut known = known();
        let message = REASON.to_owned();
        let (mut daemon, mut out) = hear(&mut known, [News::RestartNeeded { message }]);
        daemon.show(&known, &mut Vec::new());
        let now = Time::default();
        daemon.forgot(&mut Turn {
            now,
            known: &mut known,
            out: &mut out,
        });
        let mut views = Vec::new();
        daemon.show(&known, &mut views);
        assert_eq!(views, [View::Projects(Vec::new()), View::Warning(None)]);
    }
}
