//! The core of the phone app against real daemons, as the app uses it.

use std::sync::{Mutex, PoisonError};

use makima_protocol::queue::{FIELD_IN_USE, RAN_ALREADY};
use smol::block_on;
use ukai_daemon::REVOKED;
use ukai_phone::{
    Core, ThreadHandle,
    api::{
        Ask as Asked, Contact, CoreError, CoreListener, Item, Live, NewThread as Wanted,
        PermissionChoice, Placement as Place, Sent, Started, Store as KeyStore, StoreError,
        ThreadLink, ThreadListener, ThreadState as Shown, ThreadStatus, ToolState, World,
    },
    parse_ticket,
};

use super::waiting::{self, Screen};
use super::*;

/// More than an agent takes while it works.
const TOO_LONG: usize = 300 << 10;

fn behind(relay: &TestRelay) -> Machine {
    with_relay(Home::new(), relay)
}

fn with_relay(home: Home, relay: &TestRelay) -> Machine {
    let relay = Relay::Custom(relay.url());
    let host = Host::start_behind(&home.place, NetworkAccess::Host, relay, None);
    Machine::on(home, host)
}

fn ticket(machine: &mut Machine) -> String {
    let Invitation { ticket, .. } = machine.ask(&Request::Invite {});
    ticket
}

#[derive(Default)]
struct Memory(Mutex<Option<Vec<u8>>>);

impl KeyStore for Memory {
    fn load(&self) -> Result<Option<Vec<u8>>, StoreError> {
        Ok(self
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone())
    }

    fn save(&self, bytes: Vec<u8>) -> Result<(), StoreError> {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = Some(bytes);
        Ok(())
    }
}

/// What the app was told, one after the other.
#[derive(Debug)]
enum Told {
    Contact(Contact),
    World(World),
    Notice(String),
}

struct Teller(flume::Sender<Told>);

impl CoreListener for Teller {
    fn contact(&self, contact: Contact) {
        let _ = self.0.send(Told::Contact(contact));
    }

    fn world(&self, world: World) {
        let _ = self.0.send(Told::World(world));
    }

    fn notice(&self, text: String, _is_error: bool, _thread: Option<String>) {
        let _ = self.0.send(Told::Notice(text));
    }
}

struct App {
    core: Arc<Core>,
    told: flume::Receiver<Told>,
    contact: Option<Contact>,
    world: World,
    notices: Vec<String>,
}

impl App {
    fn new(store: &Arc<Memory>) -> Self {
        let (teller, told) = flume::unbounded();
        let store = Arc::clone(store) as Arc<dyn KeyStore>;
        Self {
            core: Core::new(store, Arc::new(Teller(teller))),
            told,
            contact: None,
            world: World::default(),
            notices: Vec::new(),
        }
    }

    fn enrolled(store: &Arc<Memory>, machine: &mut Machine) -> Self {
        let mut app = Self::new(store);
        app.enroll(&ticket(machine)).unwrap();
        app.wait_connected(&machine.node);
        app
    }

    fn enroll(&self, ticket: &str) -> Result<(), CoreError> {
        let ticket = parse_ticket(ticket.to_owned()).unwrap();
        block_on(self.core.enroll(ticket, PHONE.to_owned()))
    }

    fn wait_for<T>(&mut self, what: &str, mut check: impl FnMut(&Self) -> Option<T>) -> T {
        loop {
            if let Some(found) = check(self) {
                return found;
            }
            match self.told.recv_timeout(HANG_GUARD) {
                Ok(Told::Contact(contact)) => self.contact = Some(contact),
                Ok(Told::World(world)) => self.world = world,
                Ok(Told::Notice(text)) => self.notices.push(text),
                Err(error) => panic!(
                    "waiting for {what}: {error}, {:?}, {:#?}, {:?}",
                    self.contact, self.world, self.notices
                ),
            }
        }
    }

    fn wait_connected(&mut self, to: &str) {
        self.wait_for("the connection", |app| {
            let is_there =
                matches!(&app.contact, Some(Contact::Connected { machine, .. }) if machine == to);
            is_there.then_some(())
        });
    }

    fn wait_lost(&mut self) {
        self.wait_for("the link to break", |app| {
            matches!(app.contact, Some(Contact::Lost { .. })).then_some(())
        });
    }

    fn wait_refused(&mut self) -> String {
        self.wait_for("the refusal", |app| match &app.contact {
            Some(Contact::Refused { reason }) => Some(reason.clone()),
            _ => None,
        })
    }

    fn wait_state(&mut self, id: &str, state: &Shown) {
        self.wait_for("the state of the thread", |app| {
            let mut threads = app.world.threads.iter();
            threads
                .any(|thread| thread.id == id && thread.state == *state)
                .then_some(())
        });
    }

    fn start(&self, thread: Wanted) -> Started {
        block_on(self.core.start_thread(thread)).unwrap()
    }

    fn open(&self, id: &str) -> Open {
        let (sender, told) = flume::unbounded();
        let listener = Arc::new(Reader(sender));
        Open {
            handle: self.core.open_thread(id.to_owned(), listener),
            told,
            items: Vec::new(),
            live: Live::default(),
            asks: Vec::new(),
            status: ThreadStatus::default(),
            link: None,
            sent: Vec::new(),
            unqueued: Vec::new(),
        }
    }
}

enum Seen {
    Items(u32, Vec<Item>),
    Live(Live),
    Asks(Vec<Asked>),
    Status(ThreadStatus),
    Link(ThreadLink),
    Sent(u64, Sent),
    Unqueued(String),
}

struct Reader(flume::Sender<Seen>);

impl ThreadListener for Reader {
    fn items(&self, from: u32, items: Vec<Item>) {
        let _ = self.0.send(Seen::Items(from, items));
    }

    fn live(&self, live: Live) {
        let _ = self.0.send(Seen::Live(live));
    }

    fn asks(&self, asks: Vec<Asked>) {
        let _ = self.0.send(Seen::Asks(asks));
    }

    fn status(&self, status: ThreadStatus) {
        let _ = self.0.send(Seen::Status(status));
    }

    fn link(&self, link: ThreadLink) {
        let _ = self.0.send(Seen::Link(link));
    }

    fn sent(&self, id: u64, outcome: Sent) {
        let _ = self.0.send(Seen::Sent(id, outcome));
    }

    fn unqueued(&self, text: String) {
        let _ = self.0.send(Seen::Unqueued(text));
    }
}

/// A thread on the screen of the app.
struct Open {
    handle: Arc<ThreadHandle>,
    told: flume::Receiver<Seen>,
    items: Vec<Item>,
    live: Live,
    asks: Vec<Asked>,
    status: ThreadStatus,
    link: Option<ThreadLink>,
    sent: Vec<(u64, Sent)>,
    unqueued: Vec<String>,
}

impl Open {
    fn wait_for<T>(&mut self, what: &str, mut check: impl FnMut(&Self) -> Option<T>) -> T {
        loop {
            if let Some(found) = check(self) {
                return found;
            }
            let seen = self.told.recv_timeout(HANG_GUARD);
            let seen = seen.unwrap_or_else(|error| {
                panic!(
                    "waiting for {what}: {error}, {:?}, {:#?}, {:?}, {:?}, {:?}",
                    self.link, self.items, self.live, self.status, self.sent
                )
            });
            match seen {
                Seen::Items(from, items) => {
                    assert!(from as usize <= self.items.len(), "a gap before {from}");
                    self.items.truncate(from as usize);
                    self.items.extend(items);
                }
                Seen::Live(live) => self.live = live,
                Seen::Asks(asks) => self.asks = asks,
                Seen::Status(status) => self.status = status,
                Seen::Link(link) => self.link = Some(link),
                Seen::Sent(id, outcome) => self.sent.push((id, outcome)),
                Seen::Unqueued(text) => self.unqueued.push(text),
            }
        }
    }

    fn wait_link(&mut self, link: &ThreadLink) {
        self.wait_for("the thread to open", |open| {
            (open.link.as_ref() == Some(link)).then_some(())
        });
    }

    fn wait_lost(&mut self) {
        self.wait_for("the thread to lose its link", |open| {
            matches!(open.link, Some(ThreadLink::Lost { .. })).then_some(())
        });
    }

    fn wait_said(&mut self, text: &str) {
        self.wait_for(text, |open| (open.count(text) > 0).then_some(()));
    }

    /// How many items of the user and the agent have this text.
    fn count(&self, wanted: &str) -> usize {
        let is_it = |item: &&Item| match item {
            Item::User { text, .. } | Item::Agent { text } => text == wanted,
            _ => false,
        };
        self.items.iter().filter(is_it).count()
    }

    fn wait_ask(&mut self) -> Asked {
        self.wait_for("an ask", |open| open.asks.first().cloned())
    }

    fn wait_no_ask(&mut self) {
        self.wait_for("the ask to go", |open| open.asks.is_empty().then_some(()));
    }

    fn wait_working(&mut self, works: bool) {
        self.wait_for("the state of the turn", |open| {
            (open.status.working == works).then_some(())
        });
    }

    fn wait_sent(&mut self, id: u64) -> Sent {
        self.wait_for("what came of a message", |open| {
            let mut sent = open.sent.iter();
            sent.find(|(of, _)| *of == id)
                .map(|(_, outcome)| outcome.clone())
        })
    }

    /// The only call with this text in its header.
    fn wait_call(&mut self, wanted: &str, state: ToolState) -> (String, Vec<String>) {
        self.wait_for(wanted, |open| {
            open.items.iter().find_map(|item| match item {
                Item::Tool {
                    call,
                    header,
                    state: now,
                    lines,
                    ..
                } if header.contains(wanted) && *now == state => {
                    Some((call.clone(), lines.clone()))
                }
                _ => None,
            })
        })
    }

    /// Everything that was told so far counts, without waiting for more.
    fn drain(&mut self) {
        while !self.told.is_empty() {
            let left = self.told.len();
            self.wait_for("what is there", |open| {
                (open.told.len() < left).then_some(())
            });
        }
    }
}

fn id_of(started: Started) -> String {
    match started {
        Started::Thread { id, .. } => id,
        other => panic!("{other:?}"),
    }
}

/// Lets a phone in, starts a thread on another machine, follows it and answers what it asks.
#[test]
fn a_phone_works_with_a_thread() {
    assert_eq!(ukai_phone::REVOKED, REVOKED);
    let relay = TestRelay::start();
    let (mut desk, mut laptop) = (behind(&relay), behind(&relay));
    join(&mut desk, &mut laptop);
    let mut app = App::enrolled(&Arc::default(), &mut desk);
    assert!(app.core.is_enrolled());
    app.wait_for("the machines", |app| {
        let machines = &app.world.machines;
        let is_there = |id: &str| machines.iter().any(|it| it.id == id && it.online);
        let me = machines.iter().find(|it| it.is_this_phone)?;
        assert!(me.client_only && me.name == PHONE);
        (is_there(&desk.node) && is_there(&laptop.node)).then_some(())
    });
    let models = block_on(app.core.models(laptop.node.clone(), false)).unwrap();
    assert!(models.iter().any(|model| model.id == "mock/slow"));

    let started = app.start(Wanted {
        text: format!("@node:{} {PROMPT}", laptop.node),
        ..Wanted::default()
    });
    let turn = laptop.home.provider.next_turn();
    assert!(!turn.request.contains("@node"));
    let id = id_of(started);
    let mut open = app.open(&id);
    open.wait_said(PROMPT);
    open.wait_link(&ThreadLink::Ready);
    open.wait_working(true);
    app.wait_state(&id, &Shown::Working);
    turn.say("the first half, ");
    open.wait_for("the stream", |open| {
        (open.live.text == "the first half, ").then_some(())
    });
    turn.call("bash", &json!({ "command": "echo printed there" }));

    let Asked::Permission {
        id: ask,
        tool,
        scope,
        choices,
        ..
    } = open.wait_ask()
    else {
        panic!("{:?}", open.asks);
    };
    assert_eq!(
        (tool.as_str(), scope.contains("echo printed there")),
        ("bash", true)
    );
    assert!(choices.contains(&PermissionChoice::AllowOnce));
    app.wait_state(&id, &Shown::WaitsForPermission);
    open.wait_call("printed there", ToolState::Running);
    open.handle
        .answer_permission(ask, PermissionChoice::AllowOnce);
    open.wait_no_ask();
    let turn = laptop.home.provider.next_turn();
    let (call, lines) = open.wait_call("printed there", ToolState::Done);
    assert!(
        lines.iter().any(|line| line.contains("printed there")),
        "{lines:?}"
    );
    open.wait_for("how long it took", |open| {
        let mut items = open.items.iter();
        let is_timed = |item: &Item| {
            matches!(
                item,
                Item::Tool {
                    duration_ms: Some(_),
                    ..
                }
            )
        };
        items.any(is_timed).then_some(())
    });
    let body = block_on(open.handle.tool_body(call)).unwrap();
    assert!(body.contains("printed there"), "{body}");
    assert_eq!(open.count("the first half, "), 1);
    assert_eq!(open.live, Live::default());

    turn.call("question", &a_question());
    let Asked::Question {
        id: ask, questions, ..
    } = open.wait_ask()
    else {
        panic!("{:?}", open.asks);
    };
    assert_eq!(questions[0].text, QUESTION_TEXT);
    let labels: Vec<&str> = questions[0]
        .options
        .iter()
        .map(|it| it.label.as_str())
        .collect();
    assert_eq!(labels, ["left", "right"]);
    let answers = vec![vec!["right".to_owned()]];
    open.handle.answer_question(ask, Some(answers));
    let turn = laptop.home.provider.next_turn();
    assert!(turn.request.contains("right"));

    // Somebody else is faster.
    turn.call("bash", &json!({ "command": "true" }));
    open.wait_ask();
    let mut near = laptop.follow(&laptop.node, &id, "laptop");
    let (asked, params) = near.wait_method(PERMISSION);
    near.thread.answer(asked.unwrap(), &allow(&params)).unwrap();
    open.wait_no_ask();
    app.wait_for("who answered", |app| {
        let mut notices = app.notices.iter();
        notices
            .any(|text| text == "answered on laptop")
            .then_some(())
    });

    let turn = laptop.home.provider.next_turn();
    let joined = open.handle.send("one more thing".to_owned());
    assert_eq!(open.wait_sent(joined), Sent::Taken);
    turn.finish(ANSWER);
    open.wait_said(ANSWER);
    let turn = laptop.home.provider.next_turn();
    assert!(turn.request.contains("one more thing"));
    open.wait_working(true);
    let waits = open.handle.send("said too early".to_owned());
    assert_eq!(open.wait_sent(waits), Sent::Taken);
    open.wait_for("the message to queue", |open| {
        let mut queued = open.status.queued.iter();
        queued
            .any(|entry| entry.text == "said too early")
            .then_some(())
    });
    open.handle.cancel();
    open.wait_for("the message to come back", |open| {
        (open.unqueued == ["said too early"]).then_some(())
    });
    open.wait_working(false);
    laptop.host.wait_idle(&id);
    // Too late, and nobody hears it.
    turn.finish("said after the end");
    let next = open.handle.send("go on".to_owned());
    assert_eq!(open.wait_sent(next), Sent::Taken);
    let turn = laptop.home.provider.next_turn();
    assert!(turn.request.contains("go on") && !turn.request.contains("said after the end"));
    assert!(!turn.request.contains("said too early"));
    turn.finish("the end");
    open.wait_said("the end");
    assert_eq!(open.count("said after the end"), 0);

    drop(open);
    laptop.wait_state(&id, "both clients to leave", |thread| thread.attached == 1);
    block_on(app.core.stop_thread(id.clone())).unwrap();
    app.wait_state(&id, &Shown::Resting);
    block_on(app.core.delete_thread(id)).unwrap();
    app.wait_for("the thread to go", |app| {
        app.world.threads.is_empty().then_some(())
    });
    desk.stop();
    laptop.stop();
}

/// The thread goes on without the phone, which catches up without showing anything twice.
#[test]
fn a_phone_catches_up_after_a_lost_link() {
    let relay = TestRelay::start();
    let mut desk = behind(&relay);
    let store = Arc::default();
    let mut app = App::enrolled(&store, &mut desk);
    let id = id_of(app.start(Wanted {
        text: PROMPT.to_owned(),
        ..Wanted::default()
    }));
    let turn = desk.home.provider.next_turn();
    let mut open = app.open(&id);
    open.wait_link(&ThreadLink::Ready);
    // In the middle of an answer, what was missed is marked until the whole of it comes. What came
    // before it goes when the link broke before the machine had saved the last record.
    turn.say("before, ");
    open.wait_for("the stream", |open| {
        (open.live.text == "before, ").then_some(())
    });
    desk.host.daemon.set_reachable(false);
    open.wait_lost();
    assert_eq!(open.live.text, "before, ");
    turn.say("meanwhile, ");
    desk.host.daemon.set_reachable(true);
    open.wait_link(&ThreadLink::Ready);
    turn.say("after, ");
    open.wait_for("the stream to go on", |open| {
        open.live.text.ends_with("after, ").then_some(())
    });
    assert!(
        ["before, \n…\nafter, ", "\n…\nafter, "].contains(&open.live.text.as_str()),
        "{:?}",
        open.live
    );
    turn.finish("done");
    open.wait_said("before, meanwhile, after, done");
    open.wait_for("the live text to go", |open| {
        (open.live == Live::default()).then_some(())
    });
    desk.host.wait_idle(&id);
    desk.host.prompt(&id, "go on");
    let mut turn = desk.home.provider.next_turn();
    for round in ["one", "two"] {
        desk.host.daemon.set_reachable(false);
        app.wait_lost();
        open.wait_lost();
        let lost = open.handle.send("into the void".to_owned());
        let Sent::Returned { text, .. } = open.wait_sent(lost) else {
            panic!("nobody took it");
        };
        assert_eq!(text, "into the void");
        turn.finish(&format!("said in {round}"));
        desk.host.wait_idle(&id);
        desk.host.prompt(&id, &format!("asked in {round}"));
        turn = desk.home.provider.next_turn();

        desk.host.daemon.set_reachable(true);
        app.wait_connected(&desk.node);
        open.wait_link(&ThreadLink::Ready);
        open.wait_said(&format!("asked in {round}"));
        for text in [PROMPT, "said in one", &format!("said in {round}")] {
            assert_eq!(open.count(text), 1, "{text}");
        }
    }

    // The app goes to the background and comes back.
    app.core.stop();
    open.wait_lost();
    app.core.start();
    app.core.network_changed();
    open.wait_link(&ThreadLink::Ready);
    turn.finish(ANSWER);
    open.wait_said(ANSWER);
    assert_eq!(open.count(PROMPT), 1);
    assert!(!desk.home.provider.has_turn(), "nothing was sent after all");

    // It is another process now, with the same key.
    drop((open, app));
    let mut app = App::new(&store);
    assert!(app.core.is_enrolled());
    app.core.start();
    app.wait_connected(&desk.node);
    let mut open = app.open(&id);
    open.wait_said(ANSWER);
    assert_eq!(open.count(PROMPT), 1);
    desk.stop();
}

/// A message that the agent does not take is the user's again, once.
#[test]
fn a_refused_message_comes_back() {
    let relay = TestRelay::start();
    let mut desk = behind(&relay);
    let app = App::enrolled(&Arc::default(), &mut desk);
    let id = id_of(app.start(Wanted {
        text: PROMPT.to_owned(),
        ..Wanted::default()
    }));
    let turn = desk.home.provider.next_turn();
    let mut open = app.open(&id);
    open.wait_link(&ThreadLink::Ready);
    let long = "x".repeat(TOO_LONG);
    let refused = open.handle.send(long.clone());
    let taken = open.handle.send("short".to_owned());
    let Sent::Returned { text, reason } = open.wait_sent(refused) else {
        panic!("it was taken");
    };
    assert!(text == long && !reason.is_empty());
    assert_eq!(open.wait_sent(taken), Sent::Taken);
    turn.finish(ANSWER);
    let turn = desk.home.provider.next_turn();
    assert!(turn.request.contains("short") && !turn.request.contains(&long));
    turn.finish("the end");
    open.wait_said("the end");
    open.drain();
    assert_eq!(open.sent.len(), 2, "each is told of once");

    // One that fails after it was taken is not given back, and the thread says why.
    desk.home.provider.refuse_next(400);
    let failing = open.handle.send("and now?".to_owned());
    assert_eq!(open.wait_sent(failing), Sent::Taken);
    open.wait_for("the failure", |open| {
        let failure = open.status.failure.as_ref()?;
        assert!(failure.contains(REFUSED), "{failure}");
        Some(())
    });
    open.drain();
    assert_eq!(open.sent.len(), 3);

    // What was sent goes out although nobody looks any more.
    let last = open.handle.send("the last one".to_owned());
    open.handle.close();
    let turn = desk.home.provider.next_turn();
    assert!(turn.request.contains("the last one"));
    assert_eq!(open.wait_sent(last), Sent::Taken);
    turn.finish(ANSWER);
    desk.stop();
}

/// Another machine stands in for the first, until the user shuts the phone out.
#[test]
fn a_phone_finds_another_machine_and_is_shut_out() {
    let relay = TestRelay::start();
    let (mut desk, mut laptop) = (behind(&relay), behind(&relay));
    join(&mut desk, &mut laptop);
    let store = Arc::default();
    let mut app = App::enrolled(&store, &mut desk);
    app.wait_for("both machines", |app| {
        let runs = |machine: &&ukai_phone::api::Machine| !machine.client_only;
        (app.world.machines.iter().filter(runs).count() == 2).then_some(())
    });
    let laptop_node = laptop.node.clone();
    let phone = laptop.wait_for("the phone in the directory", |laptop| {
        let nodes: Vec<NodeInfo> = laptop.ask(&Request::ListNodes {});
        nodes.into_iter().find(|node| node.client_only)
    });
    desk.stop();
    app.wait_connected(&laptop_node);

    laptop.ask::<Value>(&Request::RevokeNode {
        node: phone.id,
        keep_nodes: Vec::new(),
        decline_revocations: Vec::new(),
    });
    assert_eq!(app.wait_refused(), REVOKED);
    drop(app);
    let mut app = App::new(&store);
    app.core.start();
    assert_eq!(app.wait_refused(), REVOKED);
    app.core.forget();
    app.wait_for("the empty world", |app| {
        (app.world == World::default()).then_some(())
    });
    poll_until("the key to go", || !app.core.is_enrolled());
    assert!(!App::new(&store).core.is_enrolled());
    laptop.stop();
}

/// Neither a machine that is away nor a used ticket leaves the phone half enrolled.
#[test]
fn an_enrollment_can_be_tried_again() {
    let relay = TestRelay::start();
    let mut desk = behind(&relay);
    let store = Arc::default();
    let app = App::new(&store);
    let invitation = ticket(&mut desk);
    desk.host.daemon.set_reachable(false);
    assert!(app.enroll(&invitation).is_err());
    assert!(!app.core.is_enrolled());
    desk.host.daemon.set_reachable(true);
    drop(app);
    let mut app = App::new(&store);
    app.enroll(&invitation).unwrap();
    app.wait_connected(&desk.node);

    let other = App::new(&Arc::default());
    let refused = other.enroll(&invitation).unwrap_err();
    assert_eq!(refused.to_string(), ukai_daemon::BAD_SECRET);
    assert!(!other.core.is_enrolled());
    desk.stop();
}

/// On the same network a phone needs nothing but the machine, also after the app was started anew.
#[test]
fn a_phone_works_without_a_relay() {
    let mut desk = Machine::new();
    let invitation: Invitation = desk.ask(&Request::Invite {});
    let read = parse_ticket(invitation.ticket.clone()).unwrap();
    assert_eq!(read.relay, None);
    let store = Arc::default();
    let mut app = App::new(&store);
    app.enroll(&invitation.command()).unwrap();
    app.wait_connected(&desk.node);
    let id = id_of(app.start(Wanted {
        text: PROMPT.to_owned(),
        ..Wanted::default()
    }));
    let turn = desk.home.provider.next_turn();
    drop(app);

    let mut app = App::new(&store);
    app.core.start();
    app.wait_connected(&desk.node);
    let mut open = app.open(&id);
    turn.finish(ANSWER);
    open.wait_said(ANSWER);
    desk.stop();
}

/// The user hears what a copy takes before it is made.
#[test]
fn a_phone_starts_a_thread_that_needs_a_copy() {
    let relay = TestRelay::start();
    let (mut desk, mut laptop) = (behind(&relay), behind(&relay));
    laptop.compose("return { configure = { ['transfer-policy'] = { confirm_above_bytes = 1 } } }");
    laptop.ask::<Value>(&Request::ReloadPlugins {});
    join(&mut desk, &mut laptop);
    let project = desk.add_project("app");
    let mut app = App::enrolled(&Arc::default(), &mut desk);
    app.wait_for("the project", |app| {
        let [shown] = app.world.projects.as_slice() else {
            return None;
        };
        assert_eq!((&shown.id, &shown.machine), (&project.id, &desk.node));
        Some(())
    });
    let route = block_on(app.core.route(
        "@project:app fix it".to_owned(),
        None,
        Some(laptop.node.clone()),
    ));
    let route = route.unwrap();
    assert_eq!(
        (route.text.as_str(), route.place),
        ("fix it", Place::WillCopy)
    );
    assert_eq!(route.project.as_ref(), Some(&project.id));
    let plan = block_on(app.core.copy_plan(project.id.clone(), laptop.node.clone()));
    assert!(plan.unwrap().bytes > 0);

    let started = app.start(Wanted {
        text: format!("@project:app {PROMPT}"),
        machine: Some(laptop.node.clone()),
        ..Wanted::default()
    });
    let Started::ConfirmCopy { next, plan } = started else {
        panic!("{started:?}");
    };
    assert_eq!((plan.files, &plan.from), (1, &desk.node));
    assert!(plan.question.is_some());
    let id = id_of(app.start(next));
    let turn = laptop.home.provider.next_turn();
    assert!(turn.request.contains(PROMPT));
    turn.finish(ANSWER);
    let mut open = app.open(&id);
    open.wait_said(ANSWER);
    app.wait_for("the copy", |app| {
        let copy = app.world.projects.first()?.copies.first()?;
        assert_eq!((&copy.machine, &copy.from), (&laptop.node, &desk.node));
        Some(())
    });

    // Its folder goes and comes back under the open thread.
    laptop.host.wait_idle(&id);
    let folder = PathBuf::from(laptop.thread(&id).unwrap().cwd);
    drop(open);
    block_on(app.core.stop_thread(id.clone())).unwrap();
    let moved = folder.with_extension("moved");
    fs::rename(&folder, &moved).unwrap();
    app.wait_for("the thread without its folder", |app| {
        let mut threads = app.world.threads.iter();
        threads
            .any(|thread| thread.id == id && thread.read_only)
            .then_some(())
    });
    let mut open = app.open(&id);
    open.wait_link(&ThreadLink::ReadOnly);
    open.wait_said(ANSWER);
    let sent = open.handle.send("anybody there?".to_owned());
    assert!(matches!(open.wait_sent(sent), Sent::Returned { .. }));
    fs::rename(&moved, &folder).unwrap();
    open.wait_link(&ThreadLink::Ready);
    assert_eq!(open.count(ANSWER), 1);
    desk.stop();
    laptop.stop();
}

struct InApp {
    app: App,
    open: Open,
}

impl InApp {
    fn id(&self, text: &str) -> String {
        let mut queued = self.open.status.queued.iter();
        let entry = queued.find(|entry| entry.text == text).unwrap();
        entry.id.clone()
    }
}

impl Screen for InApp {
    fn send(&mut self, text: &str) {
        let sent = self.open.handle.send(text.to_owned());
        assert_eq!(self.open.wait_sent(sent), Sent::Taken);
    }

    fn wait_listed(&mut self, text: &str, words: &str) {
        self.open.wait_for(words, |open| {
            let mut queued = open.status.queued.iter();
            queued
                .any(|entry| entry.text == text && entry.waits.as_deref() == Some(words))
                .then_some(())
        });
    }

    fn wait_gone(&mut self, text: &str) {
        self.open.wait_for("the message to go", |open| {
            let mut queued = open.status.queued.iter();
            queued.all(|entry| entry.text != text).then_some(())
        });
    }

    fn delete(&mut self, text: &str) {
        let id = self.id(text);
        self.open.handle.delete_queued(id.clone());
        self.wait_gone(text);
        assert!(self.open.unqueued.is_empty());
        // A second tap is too late.
        self.open.handle.delete_queued(id);
        self.app.wait_for("the reason", |app| {
            let mut notices = app.notices.iter();
            notices.any(|text| text == RAN_ALREADY).then_some(())
        });
    }

    fn edit(&mut self, text: &str) {
        let id = self.id(text);
        self.open.handle.edit_queued(id.clone(), true);
        self.app.wait_for("the refusal", |app| {
            let mut notices = app.notices.iter();
            notices.any(|text| text == FIELD_IN_USE).then_some(())
        });
        self.open.handle.edit_queued(id, false);
        self.open.wait_for("the message to come back", |open| {
            (open.unqueued == [text]).then_some(())
        });
    }
}

#[test]
fn waiting_messages() {
    let relay = TestRelay::start();
    let (home, discovery) = waiting::home();
    waiting::scenario(with_relay(home, &relay), &discovery, |desk, id| {
        let app = App::enrolled(&Arc::default(), desk);
        let mut open = app.open(id);
        open.wait_link(&ThreadLink::Ready);
        InApp { app, open }
    });
}
