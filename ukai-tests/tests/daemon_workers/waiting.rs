//! Messages that are sent while a turn runs. One scenario is played on every client, so that they
//! stay alike. How each of them does a step is beside its other tests.

use makima_protocol::method::{SESSION_CONFIGURE, SESSION_INPUT};
use makima_protocol::queue::{GOES_IN_AFTER_TURN, GOES_IN_NEXT_STEP};
use test_case::test_case;

use super::*;

const FIRST: &str = "a message during the call";
const SECOND: &str = "one to be deleted";
const THIRD: &str = "one to be edited";
const FOURTH: &str = "one behind a change";
const WINDOWS: [u32; 2] = [64_123, 65_321];

/// The turn that begins together with its worker is the usual one on a phone.
#[test_case(false ; "of a new thread")]
#[test_case(true ; "of a rested thread")]
fn a_message_joins_the_first_turn(rested: bool) {
    let home = Home::new();
    home.set_init(YOLO);
    let discovery = home.discover();
    let host = Host::start(&home.place);
    let (session, mut turn) = host.asking(&home);
    let [mut window, later] = WINDOWS;
    if rested {
        host.learn(&session, &discovery, window);
        turn.finish(ANSWER);
        host.wait_idle(&session);
        host.pass(IDLE_LIMIT);
        host.wait_resting(&session);
        host.prompt(&session, PROMPT);
        turn = home.provider.next_turn();
        window = later;
    }
    turn.call("bash", &json!({ "command": WAITS }));
    let folder = home.place.project();
    poll_until("the call to run", || folder.join("started").exists());
    host.learn(&session, &discovery, window);
    host.prompt(&session, FIRST);
    fs::write(folder.join("go"), "").unwrap();
    let next = home.provider.next_turn();
    assert!(next.request.contains("went"), "{}", next.request);
    assert!(next.request.contains(FIRST), "it waits for the whole turn");
    next.finish(ANSWER);
    host.wait_idle(&session);
    host.stop();
}

/// What a user does with messages that wait, on one client.
pub(super) trait Screen {
    /// Whether it shows what waits. One that does not can only send.
    const LISTS: bool = true;

    /// In place of what is in the field.
    fn send(&mut self, text: &str);

    /// Waits until a message is listed as waiting, with these words.
    fn wait_listed(&mut self, _text: &str, _words: &str) {}

    /// Waits until it is not listed any more.
    fn wait_gone(&mut self, _text: &str) {}

    fn delete(&mut self, _text: &str) {}

    /// Takes a message back, and waits until it is in the field.
    fn edit(&mut self, _text: &str) {}
}

/// A home whose agents ask for nothing, and hear of their model late.
pub(super) fn home() -> (Home, flume::Sender<Value>) {
    let home = Home::new();
    home.set_init(YOLO);
    let discovery = home.discover();
    (home, discovery)
}

/// The first turn of a thread makes a call. Meanwhile the user sends a message, deletes another
/// one, takes a third one back, and sends a fourth one after a change of the thread's settings.
pub(super) fn scenario<S: Screen>(
    mut desk: Machine,
    discovery: &flume::Sender<Value>,
    open: impl FnOnce(&mut Machine, &str) -> S,
) {
    let new = New {
        prompt: Some(PROMPT.to_owned()),
        ..New::default()
    };
    let id = desk.start(new).unwrap().thread;
    let turn = desk.home.provider.next_turn();
    let mut screen = open(&mut desk, &id);
    let folder = PathBuf::from(desk.thread(&id).unwrap().cwd);
    turn.call("bash", &json!({ "command": WAITS }));
    poll_until("the call to run", || folder.join("started").exists());
    desk.host.learn(&id, discovery, WINDOWS[0]);

    screen.send(FIRST);
    screen.wait_listed(FIRST, GOES_IN_NEXT_STEP);
    if S::LISTS {
        screen.send(SECOND);
        screen.wait_listed(SECOND, GOES_IN_NEXT_STEP);
        screen.send(THIRD);
        screen.wait_listed(THIRD, GOES_IN_NEXT_STEP);
        screen.delete(SECOND);
        screen.wait_gone(SECOND);
        screen.edit(THIRD);
    }
    fs::write(folder.join("go"), "").unwrap();
    let turn = desk.home.provider.next_turn();
    assert!(turn.request.contains("went"), "{}", turn.request);
    assert!(turn.request.contains(FIRST), "it waits for the whole turn");
    screen.wait_gone(FIRST);

    let other = desk.host.attach(&id);
    let input = other.wait_for("the agent", |message| message["method"] == SESSION_INPUT);
    let change = json!({
        "session_id": id,
        "agent": input["params"]["agent"],
        "change": { "type": "toggle_workflow" },
    });
    other.send(json!({ "id": 2, "method": SESSION_CONFIGURE, "params": change }));
    assert!(other.answer_to(2)["error"].is_null());
    screen.send(FOURTH);
    screen.wait_listed(FOURTH, GOES_IN_AFTER_TURN);
    turn.finish(ANSWER);
    let last = desk.home.provider.next_turn();
    assert!(last.request.contains(FOURTH) && last.request.contains(ANSWER));
    for gone in [SECOND, THIRD] {
        assert!(!last.request.contains(gone), "{gone} was sent");
    }
    last.finish(ANSWER);
    desk.host.wait_idle(&id);
    drop((other, screen));
    desk.stop();
}

/// It can only send: `ukai thread` has no list of what waits.
struct CommandLine {
    command: Box<dyn Fn() -> Command>,
    thread: String,
}

impl Screen for CommandLine {
    const LISTS: bool = false;

    fn send(&mut self, text: &str) {
        let mut send = (self.command)();
        send.args(["ukai", "thread", "send", &self.thread, text]);
        let sent = send.output().unwrap();
        assert!(sent.status.success(), "{sent:?}");
    }
}

#[test]
fn waiting_messages_on_the_command_line() {
    let (home, discovery) = home();
    scenario(Machine::with(home), &discovery, |desk, id| {
        let place = desk.home.place.clone();
        CommandLine {
            command: Box::new(move || place.command()),
            thread: id.to_owned(),
        }
    });
}
