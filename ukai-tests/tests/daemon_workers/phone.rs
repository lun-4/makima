//! The core of the phone app against real daemons, as the app uses it.

use std::collections::HashMap;
use std::sync::PoisonError;

use base64::{Engine as _, prelude::BASE64_STANDARD};
use makima_protocol::queue::{FIELD_IN_USE, RAN_ALREADY};
use smol::block_on;
use ukai_daemon::REVOKED;
use ukai_phone::api::{
    Action, Answers, Ask as Asked, ComposeAction, Contact, Core, Dialog, DialogAction, Draft, Item,
    Key, Listener as Shows, Live, Machine as Listed, NewThread as Form, NewThreadAction, Notice,
    PermissionChoice, Place, Placement, Project, SourceAnswer, StartQuestion, Status,
    Store as KeyStore, StoreError as Unsaved, Thread as InList, ThreadAction, ThreadLink,
    ThreadPart, ThreadState as Shown, ToolState, View, Waiting, Written,
};

use super::super::rc::ENTER;
use super::tui::{BACK, open};
use super::waiting::{self, Screen};
use super::web::PICTURE;
use super::*;

/// More than an agent takes while it works.
const TOO_LONG: usize = 300 << 10;
const RANDOM: &str = "/dev/urandom";
const VOID: &str = "into the void";
const NOT_CONNECTED: &str = "not connected";
const FEEDBACK: &str = "the right one, as always";
const PICKED: &str = "Pick: right";

fn behind(relay: &TestRelay) -> Machine {
    with_relay(Home::new(), relay)
}

fn with_relay(home: Home, relay: &TestRelay) -> Machine {
    let relay = Relay::Custom(relay.url());
    let host = Host::start_behind(&home.place, NetworkAccess::Host, relay, None);
    Machine::on(home, host)
}

fn ticket(machine: &mut Machine) -> String {
    let Invitation { phone_ticket, .. } = machine.ask(&Request::Invite {});
    phone_ticket
}

#[derive(Default)]
struct Memory(Mutex<HashMap<String, String>>);

impl KeyStore for Memory {
    fn load(&self) -> Result<HashMap<String, String>, Unsaved> {
        let slots = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(slots.clone())
    }

    fn save(&self, slot: String, text: Option<String>) -> Result<(), Unsaved> {
        let mut slots = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        match text {
            Some(text) => slots.insert(slot, text),
            None => slots.remove(&slot),
        };
        Ok(())
    }
}

struct Teller(flume::Sender<Vec<View>>);

impl Shows for Teller {
    fn show(&self, views: Vec<View>) {
        let _ = self.0.send(views);
    }

    fn begin_anew(&self) {}
}

/// A thread on the screen of the app.
#[derive(Debug, Default)]
struct Open {
    id: String,
    link: Option<ThreadLink>,
    /// How many items are before the first one here.
    first: usize,
    items: Vec<Item>,
    live: Live,
    bodies: BTreeMap<String, String>,
    asks: Vec<Asked>,
    answers: Answers,
    status: Status,
    waiting: Waiting,
    draft: Option<Draft>,
    dialog: Option<Dialog>,
}

impl Open {
    fn draw(&mut self, part: ThreadPart) {
        match part {
            ThreadPart::Link(link) => self.link = Some(link),
            ThreadPart::Items { total, at, items } => {
                let (total, at) = (total as usize, at as usize);
                if self.items.is_empty() {
                    self.first = at;
                }
                let from = at.saturating_sub(self.first);
                assert!(from <= self.items.len(), "a gap before {at}");
                if at < self.first {
                    assert_eq!(at + items.len(), self.first, "a gap behind {at}");
                    self.items.splice(..0, items);
                    self.first = at;
                } else {
                    let to = self.items.len().min(from + items.len());
                    self.items.splice(from..to, items);
                }
                self.items.truncate(total.saturating_sub(self.first));
            }
            ThreadPart::Live(news) => {
                let before = mem::take(&mut self.live);
                let kept = if news.is_anew {
                    Live::default()
                } else {
                    before
                };
                self.live = Live {
                    is_anew: false,
                    text: kept.text + &news.text,
                    thinking: kept.thinking + &news.thinking,
                    ..news
                };
            }
            ThreadPart::Body { call, text, .. } => {
                self.bodies.insert(call, text);
            }
            ThreadPart::Asks(asks) => self.asks = asks,
            ThreadPart::Answers(answers) => self.answers = answers,
            ThreadPart::Status(status) => self.status = status,
            ThreadPart::Waiting(waiting) => self.waiting = waiting,
            ThreadPart::Draft(draft) => self.draft = Some(draft),
            ThreadPart::Dialog(dialog) => self.dialog = dialog,
            ThreadPart::Title(_)
            | ThreadPart::Agents { .. }
            | ThreadPart::Setup(_)
            | ThreadPart::Surface(_)
            | ThreadPart::Tasks(_) => {}
        }
    }

    /// How many items of the user and the agent have this text.
    fn count(&self, wanted: &str) -> usize {
        let is_it = |item: &&Item| match item {
            Item::User { text, .. } | Item::Agent { text, .. } => text == wanted,
            _ => false,
        };
        self.items.iter().filter(is_it).count()
    }

    fn written(&self) -> &str {
        self.draft.as_ref().map_or("", |draft| &draft.field.text)
    }

    fn revision(&self) -> u32 {
        self.draft.as_ref().map_or(0, |draft| draft.field.revision)
    }
}

/// The app, which has one thread on screen at a time.
struct App {
    core: Arc<Core>,
    told: flume::Receiver<Vec<View>>,
    contact: Option<Contact>,
    machines: Vec<Listed>,
    projects: Vec<Project>,
    threads: Vec<InList>,
    notices: Vec<Notice>,
    form: Option<Form>,
    /// The thread that the core wants on screen.
    goes_to: Option<String>,
    open: Open,
}

impl App {
    /// It is on screen from here on.
    fn new(store: &Arc<Memory>) -> Self {
        let (teller, told) = flume::unbounded();
        let store = Arc::clone(store) as Arc<dyn KeyStore>;
        let core = Core::new(PHONE.to_owned(), store, Arc::new(Teller(teller)));
        core.awake();
        Self {
            core,
            told,
            contact: None,
            machines: Vec::new(),
            projects: Vec::new(),
            threads: Vec::new(),
            notices: Vec::new(),
            form: None,
            goes_to: None,
            open: Open::default(),
        }
    }

    fn enrolled(store: &Arc<Memory>, machine: &mut Machine) -> Self {
        let mut app = Self::new(store);
        app.enroll(&ticket(machine)).unwrap();
        app.wait_connected(&machine.node);
        app
    }

    /// For an app that did not try it yet.
    fn enroll(&mut self, ticket: &str) -> Result<(), String> {
        let mut key = [0; 32];
        let mut random = fs::File::open(RANDOM).unwrap();
        random.read_exact(&mut key).unwrap();
        self.wait_out();
        self.core.act(Action::Enroll {
            ticket: ticket.to_owned(),
            name: PHONE.to_owned(),
            key: Key(key),
        });
        self.wait_for("the enrollment", |app| match app.contact.as_ref()? {
            Contact::Out { problem, .. } => problem.clone().map(Err),
            Contact::Enrolling => None,
            _ => Some(Ok(())),
        })
    }

    fn draw(&mut self, view: View) {
        match view {
            View::Contact(contact) => self.contact = Some(contact),
            View::Machines(machines) => self.machines = machines,
            View::Projects(projects) => self.projects = projects,
            View::Threads(threads) => self.threads = threads,
            View::NewThread(form) => self.form = form,
            View::Thread { thread, part } => {
                if thread == self.open.id {
                    self.open.draw(part);
                }
            }
            View::Notice(notice) => self.notices.push(notice),
            View::Go(Place::Thread { thread }) => self.goes_to = Some(thread),
            View::Go(Place::NewThread) | View::Name(_) | View::Warning(_) | View::Revocation(_) => {
            }
        }
    }

    fn wait_for<T>(&mut self, what: &str, mut check: impl FnMut(&Self) -> Option<T>) -> T {
        loop {
            if let Some(found) = check(self) {
                return found;
            }
            match self.told.recv_timeout(HANG_GUARD) {
                Ok(views) => views.into_iter().for_each(|view| self.draw(view)),
                Err(error) => panic!(
                    "waiting for {what}: {error}, {:?}, {:#?}, {:?}, {:?}, {:#?}",
                    self.contact, self.threads, self.notices, self.form, self.open
                ),
            }
        }
    }

    fn wait_out(&mut self) {
        self.wait_for("a phone that is nobody's", |app| {
            matches!(app.contact, Some(Contact::Out { .. })).then_some(())
        });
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
            let mut threads = app.threads.iter();
            threads
                .any(|thread| thread.id == id && thread.state == *state)
                .then_some(())
        });
    }

    /// It is forgotten then.
    fn wait_notice(&mut self, wanted: &str) {
        self.wait_for(wanted, |app| {
            let mut notices = app.notices.iter();
            notices
                .any(|notice| notice.text.contains(wanted))
                .then_some(())
        });
        self.notices.clear();
    }

    fn ask(&self, request: &Request) {
        let request = serde_json::to_value(request).unwrap();
        let method = request["method"].as_str().unwrap().to_owned();
        let params = serde_json::from_str(&request["params"].to_string()).unwrap();
        block_on(self.core.ask(method, params)).unwrap();
    }

    // The form for a new thread

    fn fill(&self, action: NewThreadAction) {
        self.core.act(Action::NewThread(action));
    }

    fn open_form(&mut self) {
        self.fill(NewThreadAction::Open { project: None });
        self.wait_form("the form", |form| form.machine.as_ref().map(|_| ()));
    }

    fn wait_form<T>(&mut self, what: &str, mut check: impl FnMut(&Form) -> Option<T>) -> T {
        self.wait_for(what, |app| app.form.as_ref().and_then(&mut check))
    }

    fn write_form(&self, text: &str) {
        let revision = self.form.as_ref().unwrap().field.revision;
        self.fill(NewThreadAction::Write(written(revision, text)));
    }

    fn wait_started(&mut self) -> String {
        self.wait_for("the thread to be on screen", |app| app.goes_to.clone());
        self.goes_to.take().unwrap()
    }

    fn start(&mut self, text: &str) -> String {
        self.open_form();
        self.write_form(text);
        self.fill(NewThreadAction::Start);
        self.wait_started()
    }

    // The thread on screen

    fn open(&mut self, id: &str) {
        self.open = Open {
            id: id.to_owned(),
            ..Open::default()
        };
        let thread = id.to_owned();
        self.core.act(Action::Open { thread });
        self.wait_for("the field", |app| app.open.draft.as_ref().map(|_| ()));
    }

    fn leave(&self) {
        let thread = self.open.id.clone();
        self.core.act(Action::Leave { thread });
    }

    fn act(&self, act: ThreadAction) {
        let thread = self.open.id.clone();
        self.core.act(Action::Thread { thread, act });
    }

    /// In place of what is in the field.
    fn write(&self, text: &str) {
        let written = written(self.open.revision(), text);
        self.act(ThreadAction::Compose(ComposeAction::Write(written)));
    }

    fn try_to_send(&self, text: &str) {
        self.write(text);
        self.act(ThreadAction::Compose(ComposeAction::Send));
    }

    /// Waits until the agent has it, or it waits there.
    fn send(&mut self, text: &str) {
        let revision = self.open.revision();
        self.try_to_send(text);
        self.wait_for("the message to be taken", |app| {
            let is_out = app.open.revision() != revision && app.open.waiting.sending.is_empty();
            is_out.then_some(())
        });
        assert_eq!(self.open.written(), "", "{:?}", self.notices);
    }

    fn wait_written(&mut self, text: &str) {
        self.wait_for("the text in the field", |app| {
            (app.open.written() == text).then_some(())
        });
    }

    /// The labels of the options, once the dialog has those that `are_right`.
    fn wait_options(&mut self, what: &str, are_right: impl Fn(&[String]) -> bool) -> Vec<String> {
        self.wait_for(what, |app| {
            let dialog = app
                .open
                .dialog
                .as_ref()
                .filter(|dialog| !dialog.is_waiting)?;
            let labels: Vec<String> = dialog.options.iter().map(|it| it.label.clone()).collect();
            are_right(&labels).then_some(labels)
        })
    }

    fn in_dialog(&self, act: DialogAction) {
        let id = self.open.dialog.as_ref().expect("a dialog").id;
        self.act(ThreadAction::Dialog { id, act });
    }

    fn wait_link(&mut self, link: &ThreadLink) {
        self.wait_for("the thread to open", |app| {
            (app.open.link.as_ref() == Some(link)).then_some(())
        });
    }

    fn wait_thread_lost(&mut self) {
        self.wait_for("the thread to lose its link", |app| {
            matches!(app.open.link, Some(ThreadLink::Lost { .. })).then_some(())
        });
    }

    fn wait_said(&mut self, text: &str) {
        self.wait_for(text, |app| (app.open.count(text) > 0).then_some(()));
    }

    fn wait_live(&mut self, text: &str) {
        self.wait_for("the stream", |app| {
            app.open.live.text.ends_with(text).then_some(())
        });
    }

    fn wait_ask(&mut self) -> Asked {
        self.wait_for("an ask that takes an answer", |app| {
            let is_taken = app.open.answers == Answers::Taken;
            app.open.asks.first().filter(|_| is_taken).cloned()
        })
    }

    fn wait_no_ask(&mut self) {
        self.wait_for("the ask to go", |app| {
            app.open.asks.is_empty().then_some(())
        });
    }

    fn wait_working(&mut self, works: bool) {
        self.wait_for("the state of the turn", |app| {
            (app.open.status.is_working == works).then_some(())
        });
    }

    fn wait_queued(&mut self, text: &str) {
        self.wait_for("the message to queue", |app| {
            let mut queued = app.open.waiting.queued.iter();
            queued.any(|entry| entry.text == text).then_some(())
        });
    }

    /// The only call with this text in its header.
    fn wait_call(&mut self, wanted: &str, state: ToolState) -> (String, Vec<String>) {
        self.wait_for(wanted, |app| {
            app.open.items.iter().find_map(|item| match item {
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
}

fn written(revision: u32, text: &str) -> Written {
    Written {
        revision,
        text: text.to_owned(),
        caret: u32::try_from(text.chars().count()).unwrap(),
    }
}

/// Lets a phone in, starts a thread on another machine, follows it and answers what it asks.
#[test]
fn a_phone_works_with_a_thread() {
    let relay = TestRelay::start();
    let (mut desk, mut laptop) = (behind(&relay), behind(&relay));
    join(&mut desk, &mut laptop);
    let mut app = App::enrolled(&Arc::default(), &mut desk);
    app.wait_for("the machines", |app| {
        let is_there = |id: &str| app.machines.iter().any(|it| it.id == id && it.is_online);
        let me = app.machines.iter().find(|it| it.is_this_device)?;
        assert!(me.is_client && me.name == PHONE);
        (is_there(&desk.node) && is_there(&laptop.node)).then_some(())
    });
    app.open_form();
    let machine = Some(laptop.node.clone());
    app.fill(NewThreadAction::Machine {
        machine: machine.clone(),
    });
    app.wait_form("the machine", |form| {
        (form.machine == machine).then_some(())
    });
    app.fill(NewThreadAction::Models { refresh: false });
    app.wait_form("the models", |form| {
        let mut models = form.models.as_ref()?.iter();
        models.any(|model| model.id == "mock/slow").then_some(())
    });
    app.fill(NewThreadAction::Close);
    app.wait_for("the form to close", |app| app.form.is_none().then_some(()));

    let id = app.start(&format!("@node:{} {PROMPT}", laptop.node));
    let turn = laptop.home.provider.next_turn();
    assert!(!turn.request.contains("@node"));
    app.open(&id);
    app.wait_said(PROMPT);
    app.wait_link(&ThreadLink::Ready);
    app.wait_working(true);
    app.wait_state(&id, &Shown::Working);
    turn.say("the first half, ");
    app.wait_live("the first half, ");
    turn.call("bash", &json!({ "command": "echo printed there" }));

    let Asked::Permission {
        id: ask,
        tool,
        scopes,
        choices,
        ..
    } = app.wait_ask()
    else {
        panic!("{:?}", app.open.asks);
    };
    assert_eq!(tool, "bash");
    assert_eq!(scopes, ["echo printed there"]);
    assert!(choices.contains(&PermissionChoice::AllowOnce));
    app.wait_state(&id, &Shown::WaitsForPermission);
    app.wait_call("printed there", ToolState::Running);
    let choice = PermissionChoice::AllowOnce;
    app.act(ThreadAction::Permit { ask, choice });
    app.wait_no_ask();
    let turn = laptop.home.provider.next_turn();
    let (call, lines) = app.wait_call("printed there", ToolState::Done);
    assert!(
        lines.iter().any(|line| line.contains("printed there")),
        "{lines:?}"
    );
    app.wait_for("how long it took", |app| {
        let mut items = app.open.items.iter();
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
    app.act(ThreadAction::Look {
        call: call.clone(),
        is_seen: true,
    });
    app.wait_for("the whole output", |app| {
        let body = app.open.bodies.get(&call)?;
        body.contains("printed there").then_some(())
    });
    assert_eq!(app.open.count("the first half, "), 1);
    assert_eq!(app.open.live, Live::default());

    let mut question = a_question();
    question["questions"][0]["multiSelect"] = json!(true);
    turn.call("question", &question);
    let Asked::Question {
        id: ask, questions, ..
    } = app.wait_ask()
    else {
        panic!("{:?}", app.open.asks);
    };
    assert_eq!(questions[0].text, QUESTION_TEXT);
    assert!(questions[0].takes_many);
    let options = questions[0].options.iter();
    let labels: Vec<&str> = options.map(|it| it.label.as_str()).collect();
    assert_eq!(labels, ["left", "right"]);
    let answers = Some(vec![vec!["right".to_owned()]]);
    let feedback = Some(format!("  {FEEDBACK}\n"));
    app.act(ThreadAction::Answer {
        ask,
        answers,
        feedback,
    });
    let turn = laptop.home.provider.next_turn();
    assert!(turn.request.contains(PICKED) && turn.request.contains(FEEDBACK));
    app.wait_no_ask();

    // Somebody else is faster.
    turn.call("bash", &json!({ "command": "true" }));
    app.wait_ask();
    let mut near = laptop.follow(&laptop.node, &id, "laptop");
    let (asked, params) = near.wait_method(PERMISSION);
    near.thread.answer(asked.unwrap(), &allow(&params)).unwrap();
    app.wait_no_ask();
    app.wait_notice("answered on laptop");

    let turn = laptop.home.provider.next_turn();
    app.send("one more thing");
    turn.finish(ANSWER);
    app.wait_said(ANSWER);
    let turn = laptop.home.provider.next_turn();
    assert!(turn.request.contains("one more thing"));
    app.wait_working(true);
    app.send("said too early");
    app.wait_queued("said too early");
    app.act(ThreadAction::Stop);
    app.wait_written("said too early\n");
    app.wait_working(false);
    laptop.host.wait_idle(&id);
    // Too late, and nobody hears it.
    turn.finish("said after the end");
    app.send("go on");
    let turn = laptop.home.provider.next_turn();
    assert!(turn.request.contains("go on") && !turn.request.contains("said after the end"));
    assert!(!turn.request.contains("said too early"));
    turn.finish("the end");
    app.wait_said("the end");
    assert_eq!(app.open.count("said after the end"), 0);

    app.leave();
    let machine = laptop.node.clone();
    laptop.wait_state(&id, "both clients to leave", |thread| thread.attached == 1);
    app.ask(&Request::StopThread {
        machine: machine.clone(),
        thread: id.clone(),
    });
    app.wait_state(&id, &Shown::Resting);
    app.ask(&Request::DeleteThread {
        machine,
        thread: id,
    });
    app.wait_for("the thread to go", |app| {
        app.threads.is_empty().then_some(())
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
    let id = app.start(PROMPT);
    let turn = desk.home.provider.next_turn();
    app.open(&id);
    app.wait_link(&ThreadLink::Ready);
    let mut near = desk.follow(&desk.node, &id, "desk");
    near.wait_ready();
    // In the middle of an answer, what was missed is marked until the whole of it comes. What came
    // before it goes when the link broke before the machine had saved the last record.
    turn.say("before, ");
    app.wait_live("before, ");
    desk.host.daemon.set_reachable(false);
    app.wait_thread_lost();
    assert_eq!(app.open.live.text, "before, ");
    turn.say("meanwhile, ");
    // Missed only once the worker said it.
    near.wait_text("meanwhile, ");
    drop(near);
    desk.host.daemon.set_reachable(true);
    app.wait_link(&ThreadLink::Ready);
    turn.say("after, ");
    app.wait_live("after, ");
    let live = app.open.live.text.as_str();
    assert!(
        ["before, \n…\nafter, ", "…\nafter, "].contains(&live),
        "{live:?}"
    );
    turn.finish("done");
    app.wait_said("before, meanwhile, after, done");
    app.wait_for("the live text to go", |app| {
        (app.open.live == Live::default()).then_some(())
    });
    desk.host.wait_idle(&id);
    desk.host.prompt(&id, "go on");
    let mut turn = desk.home.provider.next_turn();
    for round in ["one", "two"] {
        desk.host.daemon.set_reachable(false);
        app.wait_lost();
        app.wait_thread_lost();
        app.notices.clear();
        app.try_to_send(VOID);
        app.wait_notice(NOT_CONNECTED);
        turn.finish(&format!("said in {round}"));
        desk.host.wait_idle(&id);
        desk.host.prompt(&id, &format!("asked in {round}"));
        turn = desk.home.provider.next_turn();

        desk.host.daemon.set_reachable(true);
        app.wait_connected(&desk.node);
        app.wait_link(&ThreadLink::Ready);
        app.wait_said(&format!("asked in {round}"));
        for text in [PROMPT, "said in one", &format!("said in {round}")] {
            assert_eq!(app.open.count(text), 1, "{text}");
        }
    }

    // The app goes to the background and comes back.
    app.core.asleep();
    app.wait_for("the thread to rest", |app| {
        (app.open.link != Some(ThreadLink::Ready)).then_some(())
    });
    app.core.awake();
    app.wait_link(&ThreadLink::Ready);
    turn.finish(ANSWER);
    app.wait_said(ANSWER);
    assert_eq!(app.open.count(PROMPT), 1);
    assert!(!desk.home.provider.has_turn(), "nothing was sent after all");

    // It is another process now, with the same key and what was not sent.
    drop(app);
    let mut app = App::new(&store);
    app.wait_connected(&desk.node);
    app.open(&id);
    assert_eq!(app.open.written(), VOID);
    app.wait_said(ANSWER);
    assert_eq!(app.open.count(PROMPT), 1);
    desk.stop();
}

/// A message that the agent does not take is the user's again, once.
#[test]
fn a_refused_message_comes_back() {
    let relay = TestRelay::start();
    let mut desk = behind(&relay);
    let mut app = App::enrolled(&Arc::default(), &mut desk);
    let id = app.start(PROMPT);
    let turn = desk.home.provider.next_turn();
    app.open(&id);
    app.wait_link(&ThreadLink::Ready);
    let long = "x".repeat(TOO_LONG);
    app.try_to_send(&long);
    app.wait_written(&long);
    app.wait_for("the reason", |app| {
        let mut notices = app.notices.iter();
        notices.any(|notice| notice.is_error).then_some(())
    });
    app.send("short");
    turn.finish(ANSWER);
    let turn = desk.home.provider.next_turn();
    assert!(turn.request.contains("short") && !turn.request.contains(&long));
    turn.finish("the end");
    app.wait_said("the end");

    // One that fails after it was taken is not given back, and the thread says why.
    desk.home.provider.refuse_next(400);
    app.send("and now?");
    app.wait_for("the failure", |app| {
        let failure = app.open.status.failure.as_ref()?;
        assert!(failure.contains(REFUSED), "{failure}");
        Some(())
    });
    assert_eq!(app.open.written(), "");

    // One that is on its way goes out before the app sleeps, and does not come back.
    app.try_to_send("on the way");
    app.core.asleep();
    let turn = desk.home.provider.next_turn();
    assert!(turn.request.contains("on the way"));
    app.wait_for("the thread to rest", |app| {
        (app.open.link != Some(ThreadLink::Ready)).then_some(())
    });
    app.core.awake();
    app.wait_link(&ThreadLink::Ready);
    assert_eq!(app.open.written(), "");
    turn.finish("still there");
    app.wait_said("still there");

    // What was sent goes out although nobody looks any more.
    app.try_to_send("the last one");
    app.leave();
    let turn = desk.home.provider.next_turn();
    assert!(turn.request.contains("the last one"));
    turn.finish(ANSWER);
    desk.stop();
}

/// The app shows no windows of plugins, so `/btw` answers it in text, also while somebody else looks at
/// the thread who has windows.
#[test]
fn a_plugin_answers_a_phone_in_text() {
    const ASK: &str = "/btw why is that?";
    let relay = TestRelay::start();
    let mut desk = behind(&relay);
    let mut app = App::enrolled(&Arc::default(), &mut desk);
    let thread = app.start(PROMPT);
    let turn = desk.home.provider.next_turn();
    app.open(&thread);
    app.wait_link(&ThreadLink::Ready);
    let mut tui = open(&desk);
    tui.wait_for_text(PROMPT);
    tui.type_keys(ENTER);
    tui.wait_for_text(BACK);

    app.send(ASK);
    let question = desk.home.provider.next_turn();
    assert!(question.request.contains("why is that?") && question.request.contains(PROMPT));
    question.finish("because\nof the milk");
    app.wait_for("the answer", |app| {
        let mut notices = app.notices.iter();
        let answer = notices.find(|notice| notice.text.contains("because"))?;
        assert_eq!(answer.text, format!("{ASK}\n\nbecause\nof the milk"));
        assert!(answer.is_kept && !answer.is_error);
        Some(())
    });
    tui.wait_for_frame(" /btw ", false);

    desk.home.provider.refuse_next(400);
    app.send(ASK);
    app.wait_notice(REFUSED);
    turn.finish(ANSWER);
    app.wait_said(ANSWER);
    assert_eq!(app.open.count(ASK), 0);
    drop(tui);
    desk.stop();
}

/// A picture waits with its message, and comes back with it for the app to show.
#[test]
fn a_picture_comes_back_with_its_message() {
    const LOOK: &str = "look at it";
    const PNG: &str = "image/png";
    const ATTACHED: u32 = 1;
    let relay = TestRelay::start();
    let mut desk = behind(&relay);
    desk.home.let_it_see();
    let mut app = App::enrolled(&Arc::default(), &mut desk);
    let thread = app.start(PROMPT);
    let turn = desk.home.provider.next_turn();
    app.open(&thread);
    app.wait_link(&ThreadLink::Ready);
    let data = BASE64_STANDARD.encode(PICTURE);
    app.act(ThreadAction::Compose(ComposeAction::Attach {
        id: ATTACHED,
        name: "pixel.png".to_owned(),
        media_type: PNG.to_owned(),
        bytes: PICTURE.len() as u64,
    }));
    app.act(ThreadAction::Compose(ComposeAction::Attached {
        id: ATTACHED,
        data: data.clone(),
    }));
    app.try_to_send(LOOK);
    app.wait_queued(LOOK);
    let id = app.queued(LOOK);
    app.act(ThreadAction::EditQueued { id });
    app.wait_written(LOOK);
    let returned = app.open.draft.as_ref().unwrap().pictures[0].id;
    assert_ne!(returned, ATTACHED);
    let shown = block_on(app.core.attachment(thread.clone(), returned)).unwrap();
    let shown: Value = serde_json::from_str(shown.text()).unwrap();
    assert_eq!(shown, json!({ "type": PNG, "data": data }));
    block_on(app.core.attachment(thread, ATTACHED)).unwrap_err();
    app.act(ThreadAction::Compose(ComposeAction::Send));
    app.wait_queued(LOOK);
    turn.finish(ANSWER);
    let turn = desk.home.provider.next_turn();
    assert!(turn.request.contains(LOOK) && turn.request.contains(&data));
    turn.finish(ANSWER);
    desk.stop();
}

/// The prompts that were sent on the machine of the thread can be written again, and deleted there.
#[test]
fn a_phone_writes_an_earlier_prompt_again_and_deletes_one() {
    const FIRST: &str = "the first prompt";
    const GONE: &str = "a prompt to forget";
    const DRAFT: &str = "half written";
    let relay = TestRelay::start();
    let mut desk = behind(&relay);
    let mut app = App::enrolled(&Arc::default(), &mut desk);
    let thread = app.start(PROMPT);
    desk.home.provider.next_turn().finish(ANSWER);
    app.open(&thread);
    app.wait_link(&ThreadLink::Ready);
    for text in [FIRST, GONE] {
        app.send(text);
        desk.home.provider.next_turn().finish(ANSWER);
    }
    app.write(DRAFT);

    app.act(ThreadAction::History);
    let listed = app.wait_options("the prompts of the desk", |_| true);
    assert_eq!(listed[..2], [GONE, FIRST]);
    app.in_dialog(DialogAction::Remove { option: 0 });
    let left = app.wait_options("one prompt less", |left| left.len() < listed.len());
    assert_eq!(left, listed[1..]);
    app.in_dialog(DialogAction::Choose { option: 0 });
    app.wait_written(FIRST);
    app.wait_for("the dialog to close", |app| {
        app.open.dialog.is_none().then_some(())
    });
    let is_earlier = |app: &App| app.open.draft.as_ref().is_some_and(|it| it.is_earlier);
    assert!(is_earlier(&app), "the app shows its way back to the draft");
    app.act(ThreadAction::Compose(ComposeAction::Unrecall));
    app.wait_written(DRAFT);
    assert!(!is_earlier(&app));

    app.act(ThreadAction::History);
    assert_eq!(app.wait_options("the prompts again", |_| true), left);
    app.in_dialog(DialogAction::Close);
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
        let runs = |machine: &&Listed| !machine.is_client;
        (app.machines.iter().filter(runs).count() == 2).then_some(())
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
    assert_eq!(app.wait_refused(), REVOKED);
    app.core.act(Action::Forget);
    app.wait_out();
    assert!(app.machines.is_empty());
    drop(app);
    poll_until("the key to go", || store.load().unwrap().is_empty());
    App::new(&store).wait_out();
    laptop.stop();
}

/// Neither a machine that is away nor a used ticket leaves the phone half enrolled.
#[test]
fn an_enrollment_can_be_tried_again() {
    let relay = TestRelay::start();
    let mut desk = behind(&relay);
    let store = Arc::default();
    let mut app = App::new(&store);
    let invitation = ticket(&mut desk);
    desk.host.daemon.set_reachable(false);
    assert!(app.enroll(&invitation).is_err());
    desk.host.daemon.set_reachable(true);
    drop(app);
    let mut app = App::new(&store);
    app.enroll(&invitation).unwrap();
    app.wait_connected(&desk.node);

    let mut other = App::new(&Arc::default());
    let refused = other.enroll(&invitation);
    assert_eq!(refused, Err(ukai_daemon::BAD_SECRET.to_owned()));
    desk.stop();
}

/// On the same network a phone needs nothing but the machine, also after the app was started anew.
#[test]
fn a_phone_works_without_a_relay() {
    let mut desk = Machine::new();
    let invitation: Invitation = desk.ask(&Request::Invite {});
    let store = Arc::default();
    let mut app = App::new(&store);
    let problem = |needs_relay| {
        let text = invitation.phone_ticket.clone();
        app.core.ticket_problem(text, needs_relay)
    };
    assert!(problem(true).is_some() && problem(false).is_none());
    app.enroll(&invitation.phone_ticket).unwrap();
    app.wait_connected(&desk.node);
    let id = app.start(PROMPT);
    let turn = desk.home.provider.next_turn();
    drop(app);

    let mut app = App::new(&store);
    app.wait_connected(&desk.node);
    app.open(&id);
    turn.finish(ANSWER);
    app.wait_said(ANSWER);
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
        let [shown] = app.projects.as_slice() else {
            return None;
        };
        assert_eq!((&shown.id, &shown.machine), (&project.id, &desk.node));
        Some(())
    });
    app.open_form();
    app.fill(NewThreadAction::Machine {
        machine: Some(laptop.node.clone()),
    });
    app.wait_form("the machine", |form| {
        (form.machine.as_ref() == Some(&laptop.node)).then_some(())
    });
    app.write_form(&format!("@project:app {PROMPT}"));
    app.wait_form("the size of the copy", |form| {
        let mut machines = form.machines.iter();
        let placed = machines.find(|choice| choice.machine == laptop.node)?;
        let is_measured =
            matches!(placed.placement, Placement::WillCopy { bytes: Some(bytes) } if bytes > 0);
        (is_measured && form.project.as_ref() == Some(&project.id)).then_some(())
    });
    app.wait_form("the text without the mention", |form| {
        (form.field.text == PROMPT).then_some(())
    });
    app.fill(NewThreadAction::Start);
    let asked = app.wait_form("the question", |form| form.question.clone());
    let StartQuestion::Copy {
        from,
        files,
        question,
        ..
    } = asked
    else {
        panic!("{asked:?}");
    };
    assert_eq!((files, &from), (1, &desk.node));
    assert!(question.is_some());
    app.fill(NewThreadAction::Answer(SourceAnswer::Copy));
    let id = app.wait_started();
    let turn = laptop.home.provider.next_turn();
    assert!(turn.request.contains(PROMPT));
    turn.finish(ANSWER);
    app.open(&id);
    app.wait_said(ANSWER);
    app.wait_for("the copy", |app| {
        let copy = app.projects.first()?.copies.first()?;
        assert_eq!((&copy.machine, &copy.from), (&laptop.node, &desk.node));
        Some(())
    });

    // Its folder goes and comes back under the open thread.
    laptop.host.wait_idle(&id);
    let folder = PathBuf::from(laptop.thread(&id).unwrap().cwd);
    app.leave();
    app.ask(&Request::StopThread {
        machine: laptop.node.clone(),
        thread: id.clone(),
    });
    let moved = folder.with_extension("moved");
    fs::rename(&folder, &moved).unwrap();
    app.wait_for("the thread without its folder", |app| {
        let mut threads = app.threads.iter();
        threads
            .any(|thread| thread.id == id && thread.is_read_only)
            .then_some(())
    });
    app.open(&id);
    app.wait_link(&ThreadLink::ReadOnly);
    app.wait_said(ANSWER);
    app.try_to_send("anybody there?");
    app.wait_notice("folder of this thread is gone");
    fs::rename(&moved, &folder).unwrap();
    app.wait_link(&ThreadLink::Ready);
    assert_eq!(app.open.count(ANSWER), 1);
    desk.stop();
    laptop.stop();
}

impl App {
    fn queued(&self, text: &str) -> String {
        let mut queued = self.open.waiting.queued.iter();
        let entry = queued.find(|entry| entry.text == text).unwrap();
        entry.id.clone()
    }
}

impl Screen for App {
    fn send(&mut self, text: &str) {
        Self::send(self, text);
    }

    fn wait_listed(&mut self, text: &str, words: &str) {
        self.wait_for(words, |app| {
            let mut queued = app.open.waiting.queued.iter();
            queued
                .any(|entry| entry.text == text && entry.goes_in.as_deref() == Some(words))
                .then_some(())
        });
    }

    fn wait_gone(&mut self, text: &str) {
        self.wait_for("the message to go", |app| {
            let mut queued = app.open.waiting.queued.iter();
            queued.all(|entry| entry.text != text).then_some(())
        });
    }

    fn delete(&mut self, text: &str) {
        let id = self.queued(text);
        self.act(ThreadAction::DeleteQueued { id: id.clone() });
        self.wait_gone(text);
        // A second tap is too late.
        self.act(ThreadAction::DeleteQueued { id });
        self.wait_notice(RAN_ALREADY);
        assert_eq!(self.open.written(), "");
    }

    fn edit(&mut self, text: &str) {
        let id = self.queued(text);
        self.write("something else");
        self.act(ThreadAction::EditQueued { id: id.clone() });
        self.wait_notice(FIELD_IN_USE);
        self.write("");
        self.act(ThreadAction::EditQueued { id });
        self.wait_written(text);
    }
}

#[test]
fn waiting_messages() {
    let relay = TestRelay::start();
    let (home, discovery) = waiting::home();
    waiting::scenario(with_relay(home, &relay), &discovery, |desk, id| {
        let mut app = App::enrolled(&Arc::default(), desk);
        app.open(id);
        app.wait_link(&ThreadLink::Ready);
        app
    });
}
