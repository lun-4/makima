//! What a tab of makima shows of a conversation: once as it went on, and once more after the session was
//! opened again from what was saved. A file beside this one has the rows of each scenario, first those of
//! the main chat and then, behind [`CHILD`], those of each agent. With [`WRITE_ENV`] the files are written
//! anew. A row behind `?` is there by chance; such a mark is made by hand.

use std::cell::Cell;

use test_case::test_case;

use super::super::rc::{ENTER, INTERRUPT, PROMPT_MARK, only_session, open_by, store, until_turn};
use super::super::terminal::Tui;
use super::both::rows;
use super::tui::TOO_EARLY;
use super::web::PICTURE;
use super::*;

const WRITE_ENV: &str = "MAKIMA_TEST_WRITE";
/// Of `makima-ui/src/app/outbox/drawn.rs`.
const FILE_ENV: &str = "MAKIMA_TEST_CONVERSATIONS";
const LISTS: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/daemon_workers/talks");
/// How long nothing more has to come before a list is written.
const QUIET: Duration = Duration::from_secs(3);
const ESCAPE_TWICE: &[u8] = b"\x1b[27u\x1b[27u";
const SHIFT_TAB: &[u8] = b"\x1b[Z";
const CHILD: &str = "agent:";
/// Of a listed row that is not always there.
const BY_CHANCE: &str = "? ";
const PLANS: &str = "/plans/";
/// How long something ran is behind that.
const STOPPED: &str = "cancelled by user after ";
/// Of the prompt that has a plan in it.
const CAPTURED: &str = ".md.";
const CAPTURED_END: &str = " revision of the file.";
const DOWN: &[u8] = b"\x1b[B";
const CLEAR_FIELD: &[u8] = b"\x15";
/// Says so before that, which is in the command in another way.
const SLEEPS: &str = "echo 1$((1+1))3; sleep 100";
const SLEEPS_SAYS: &str = "123";
/// It prints something, as the plugin draws a call that failed without a word in two ways: with "No
/// output" when it ends, and without that when it is drawn again.
const FAILS: &str = "echo no; exit 3";
/// In the field, for as long as a turn goes on.
const WORKS: &str = "Queue another prompt";
const DONE: &str = "that is all of it";
const RESEND: &str = "/resend";

struct Talk {
    home: Home,
    tui: Tui,
    scenario: &'static str,
    /// How many times it was opened.
    opened: usize,
}

impl Talk {
    fn new(scenario: &'static str, init: &str) -> Self {
        Self::on(scenario, init, |_| {})
    }

    fn on(scenario: &'static str, init: &str, prepare: impl FnOnce(&Home)) -> Self {
        let home = Home::new();
        home.set_init(init);
        prepare(&home);
        let tui = Self::open(&home, 0, &[], PROMPT_MARK);
        Self {
            home,
            tui,
            scenario,
            opened: 0,
        }
    }

    fn file(home: &Home, opened: usize) -> PathBuf {
        home.place.0.join(format!("conversations-{opened}.jsonl"))
    }

    /// Once it `shows` that.
    fn open(home: &Home, opened: usize, args: &[&str], shows: &str) -> Tui {
        let mut command = home.command();
        command.env(FILE_ENV, Self::file(home, opened));
        let tui = open_by(command, args);
        tui.wait_for_text(shows);
        tui
    }

    /// Waits for this makima to end, and opens the session in another one, from what was saved.
    fn opens_again(self) -> Self {
        self.opens_again_to(PROMPT_MARK)
    }

    /// As [`Self::opens_again`], until the new one `shows` that.
    fn opens_again_to(self, shows: &str) -> Self {
        let Self {
            home,
            tui,
            scenario,
            opened,
        } = self;
        tui.wait();
        let session = only_session(&home);
        poll_until("the session to be free", || home.place.is_free(&session));
        let opened = opened + 1;
        let tui = Self::open(&home, opened, &["-c", &session], shows);
        Self {
            home,
            tui,
            scenario,
            opened,
        }
    }

    /// Opens the session again after a `kill -9`.
    fn dies(self) -> Self {
        self.dies_to(PROMPT_MARK)
    }

    /// As [`Self::dies`], until the new one `shows` that.
    fn dies_to(self, shows: &str) -> Self {
        let id = i32::try_from(self.tui.child.id()).unwrap();
        // SAFETY: no memory is involved.
        unsafe { libc::kill(id, libc::SIGKILL) };
        self.opens_again_to(shows)
    }

    fn write(&mut self, text: &str) {
        self.tui.type_keys(text.as_bytes());
        self.tui.wait_for_text(text);
        self.tui.type_keys(ENTER);
    }

    fn ask(&mut self, text: &str) -> Turn {
        self.write(text);
        self.next_turn()
    }

    fn answered(&mut self, text: &str, answer: &str) {
        self.ask(text).finish(answer);
        self.tui.wait_for_text(answer);
    }

    fn run_shell(&mut self, command: &str, shown: &str) {
        self.tui.type_keys(command.as_bytes());
        self.tui.wait_for_text("[BASH]");
        self.tui.type_keys(ENTER);
        self.tui.wait_for_text(shown);
    }

    fn next_turn(&self) -> Turn {
        self.home.provider.next_turn()
    }

    /// The turns of a new agent, and of the one that started it, which go on side by side.
    fn child_and_main(&self) -> (Turn, Turn) {
        let [first, second] = [(); 2].map(|()| self.next_turn());
        match first.request.contains(PROMPT) {
            true => (second, first),
            false => (first, second),
        }
    }

    /// The rows of each chat by now.
    fn shown(&self) -> String {
        let lines = fs::read_to_string(Self::file(&self.home, self.opened)).unwrap_or_default();
        let mut chats: Vec<(String, Value)> = Vec::new();
        for line in lines.lines() {
            // The last one may not be written to its end.
            let Ok((agent, shown)) = serde_json::from_str::<(String, Value)>(line) else {
                continue;
            };
            chats.retain(|(known, _)| *known != agent);
            chats.push((agent, shown));
        }
        chats.sort_by_key(|(_, shown)| !shown["is_main"].as_bool().unwrap());
        let mut all = String::new();
        for (index, (_, shown)) in chats.iter().enumerate() {
            if index > 0 {
                all += &format!("{CHILD}\n");
            }
            let rows: Vec<String> = serde_json::from_value(shown["rows"].clone()).unwrap();
            for row in rows {
                // The name of a plan decides where this one ends.
                if let Some((before, _)) = row.split_once(CAPTURED) {
                    all += &format!("{before}{CAPTURED}\n");
                } else if !row.ends_with(CAPTURED_END) {
                    all += &format!("{row}\n");
                }
            }
        }
        self.without_names(&all)
    }

    /// Leaves out what is another one each time.
    fn without_names(&self, text: &str) -> String {
        let text = text.replace(self.home.place.0.to_str().unwrap(), "~");
        let rows = text.lines().map(|row| {
            let mut row = row.to_owned();
            if let Some((before, name)) = row.split_once(PLANS) {
                let end = name.find(".md").unwrap_or(0);
                // A longer name leaves less room before what is at the right.
                let words = name[end..].split("  ").map(|words| words.trim_matches(' '));
                let words: Vec<&str> = words.filter(|words| !words.is_empty()).collect();
                row = format!("{before}{PLANS}a-plan{}", words.join("  "));
            }
            if let Some((before, time)) = row.split_once(STOPPED) {
                let unit = time.trim_start_matches(|letter: char| letter.is_ascii_digit());
                row = format!("{before}{STOPPED}some {unit}");
            }
            row + "\n"
        });
        rows.collect()
    }

    /// The rows once no turn goes on.
    fn shown_at_rest(&mut self) -> String {
        self.tui.wait_for_frame(WORKS, false);
        self.wait_for_row("        slow");
        self.shown()
    }

    fn wait_for_row(&self, start: &str) {
        let deadline = Instant::now() + HANG_GUARD;
        while !self.shown().lines().any(|row| row.starts_with(start)) {
            assert!(Instant::now() < deadline, "no row begins with {start}");
            thread::sleep(OFTEN);
        }
    }

    /// Waits until the rows are those of the list `step`.
    fn compare(&self, step: &str) {
        if let Some(keep) = env::var_os("MAKIMA_TEST_KEEP") {
            thread::sleep(std::time::Duration::from_secs(3));
            let to = Path::new(&keep).join(format!("{}.{step}.jsonl", self.scenario));
            let drawn = fs::read_to_string(Self::file(&self.home, self.opened)).unwrap_or_default();
            return fs::write(to, drawn.replace(self.home.place.0.to_str().unwrap(), "~")).unwrap();
        }
        let list = Path::new(LISTS).join(format!("{}.{step}.txt", self.scenario));
        if env::var_os(WRITE_ENV).is_some() {
            thread::sleep(QUIET);
            let found = self.shown();
            return fs::write(list, found).unwrap();
        }
        let listed = fs::read_to_string(&list).unwrap();
        let deadline = Instant::now() + HANG_GUARD;
        loop {
            let found = self.shown();
            if is_listed(&found, &listed) {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "{} differs.\nlisted:\n{listed}\nfound:\n{found}",
                list.display()
            );
            thread::sleep(OFTEN);
        }
    }

    /// Looks at it when all was said, and once more after it was opened again.
    fn compare_both(mut self) {
        self.tui.wait_for_text(DONE);
        // Before that, the keys would stop the turn.
        self.tui.wait_for_frame(WORKS, false);
        self.compare("live");
        for _ in 0..2 {
            self.tui.type_keys(INTERRUPT);
        }
        let again = self.opens_again();
        again.tui.wait_for_text(DONE);
        again.compare("again");
    }
}

/// Whether `found` is all that is `listed`, apart from what is there only by chance.
fn is_listed(found: &str, listed: &str) -> bool {
    let mut listed = listed.lines();
    let is_there = found.lines().all(|row| {
        listed.find_map(|listed| match listed.strip_prefix(BY_CHANCE) {
            Some(listed) => (listed == row).then_some(true),
            None => Some(listed == row),
        }) == Some(true)
    });
    is_there && listed.all(|listed| listed.starts_with(BY_CHANCE))
}

fn think(turn: &Turn, text: &str) {
    let thought = chunk(json!({ "reasoning_content": text }), None);
    turn.reply.send(thought).unwrap();
}

#[test]
fn tools() {
    let mut talk = Talk::new("tools", YOLO);
    let project = talk.home.place.project();
    let at = |name: &str| project.join(name).to_str().unwrap().to_owned();
    fs::write(at("a.rs"), "fn main() {\n    println!(\"one\");\n}\n").unwrap();
    let turn = talk.ask(PROMPT);
    think(&turn, "let me think");
    turn.say("# Title\n\nsome **bold** text\n");
    let missing = json!({ "path": at("nothing"), "offset": 1, "limit": 20 });
    turn.call_all(&[
        ("bash", &json!({ "command": "echo hello" })),
        (
            "bash",
            &json!({ "command": "seq 60", "description": "counts" }),
        ),
        ("bash", &json!({ "command": FAILS })),
        ("bash", &json!({ "command": "true" })),
        (
            "write",
            &json!({ "content": "one\ntwo\n", "path": at("b.txt") }),
        ),
        (
            "read",
            &json!({ "path": at("a.rs"), "offset": 1, "limit": 20 }),
        ),
        ("read", &missing),
    ]);
    let turn = talk.next_turn();
    turn.say("\n\n");
    // In the order of the alphabet, as the names of a value have another order in some builds.
    // Calls beside it read the other file, and it is empty for a moment while it is written.
    let edit =
        |from: &str| json!({ "new_string": "three", "old_string": from, "path": at("b.txt") });
    let todos = json!([
        { "content": "one", "status": "pending" },
        { "content": "two", "status": "completed" },
    ]);
    turn.call_all(&[
        ("edit", &edit("one")),
        ("edit", &edit("missing")),
        ("glob", &json!({ "pattern": "*.rs" })),
        ("glob", &json!({ "pattern": "*.nothing" })),
        ("grep", &json!({ "pattern": "main" })),
        ("grep", &json!({ "pattern": "no such text" })),
        ("index", &json!({ "path": at("a.rs") })),
        ("webfetch", &json!({ "url": "http://127.0.0.1:1/" })),
        ("no_such_tool", &json!({ "a": 1 })),
        ("bash", &json!({ "nothing": 1 })),
        ("todo_write", &json!({ "todos": todos })),
        ("code_execution", &json!({ "code": "print(1)\nprint(2)" })),
    ]);
    talk.next_turn().finish(DONE);
    talk.compare_both();
}

#[test]
fn calls_of_calls_and_agents() {
    let mut talk = Talk::new("nested", YOLO);
    talk.ask(PROMPT).call(
        "batch",
        &json!({ "tool_calls": [
            { "tool": "bash", "parameters": { "command": "echo in a batch" } },
            { "tool": "bash", "parameters": { "command": FAILS } },
            { "tool": "glob", "parameters": { "pattern": "*.nothing" } },
        ] }),
    );
    let spawn = json!({ "description": "a scout", "prompt": "look around" });
    talk.next_turn().call("task_spawn", &spawn);
    let (scout, main) = talk.child_and_main();
    main.finish("somebody looks");
    scout.call("bash", &json!({ "command": "echo from the scout" }));
    talk.next_turn().finish("nothing there");
    talk.next_turn().finish(DONE);
    talk.compare_both();
}

#[test]
fn the_list_of_agents_shows_the_command_that_one_runs() {
    const ABOUT: &str = "Wait a long while";
    const NAME: &str = "a scout";
    const LIST: &[u8] = b"\x18";
    let mut talk = Talk::new("", YOLO);
    let spawn = json!({ "description": NAME, "prompt": "look around" });
    talk.ask(PROMPT).call("task_spawn", &spawn);
    let (scout, main) = talk.child_and_main();
    main.finish("somebody looks");
    talk.tui.wait_for_text("somebody looks");
    talk.tui.type_keys(LIST);
    talk.tui.wait_for_text("Tasks");
    scout.call("bash", &json!({ "command": SLEEPS, "description": ABOUT }));
    // What it prints by then does not take the place of what it is.
    let is_shown = |row: &String| row.contains(ABOUT) && row.contains(NAME) && !row.contains(" 0s");
    talk.tui.wait_until("the command in the list", |frame| {
        rows(frame).iter().any(is_shown)
    });
}

#[test]
fn an_agent_that_fails() {
    let mut talk = Talk::new("failed-agent", YOLO);
    let spawn = json!({ "description": "a scout", "prompt": "look around" });
    talk.ask(PROMPT).call("task_spawn", &spawn);
    let (scout, main) = talk.child_and_main();
    main.finish("somebody looks");
    talk.home.provider.refuse_next(400);
    scout.call("bash", &json!({ "command": "echo from the scout" }));
    talk.next_turn().finish(DONE);
    talk.compare_both();
}

#[test]
fn commands_of_the_user_and_a_job() {
    let mut talk = Talk::new("shells", YOLO);
    talk.answered(PROMPT, ANSWER);
    talk.run_shell("! echo 1$((1+1))3", "123");
    talk.run_shell("!! echo 4$((2+3))6", "456");
    // More than what is shown of it.
    talk.run_shell("! seq 60", "(60 lines)");
    talk.run_shell("! seq 70; exit 3", "(70 lines)");
    let job = json!({ "command": "sleep 1; echo from behind", "background": true });
    talk.ask("go on").call("bash", &job);
    talk.next_turn().finish("it runs");
    talk.next_turn().finish(DONE);
    talk.compare_both();
}

#[test]
fn compactions() {
    let mut talk = Talk::new("compactions", YOLO);
    talk.answered(PROMPT, ANSWER);
    talk.answered("/compact", "the summary of it all");
    talk.answered("more", "more of it");
    talk.home.provider.refuse_next(400);
    talk.write("/compact");
    talk.tui.wait_for_text("Compaction failed");
    let turn = talk.ask("/compact");
    talk.tui.type_keys(ESCAPE_TWICE);
    talk.tui.wait_for_text("Compaction cancelled");
    drop(turn);
    talk.answered("/compact", "another summary");
    talk.ask("still there").finish(DONE);
    talk.compare_both();
}

#[test]
fn a_stop_in_an_answer() {
    let mut talk = Talk::new("stopped-answer", YOLO);
    let turn = talk.ask(PROMPT);
    turn.say("half of an ans");
    talk.tui.wait_for_text("half of an ans");
    talk.tui.type_keys(ESCAPE_TWICE);
    talk.tui.wait_for_text("Cancelled");
    turn.assert_cut_off();
    talk.ask("again").finish(DONE);
    talk.compare_both();
}

/// What the user stops a model for is often in there.
#[test]
fn a_stop_in_thoughts() {
    let mut talk = Talk::new("stopped-thoughts", YOLO);
    let turn = talk.ask(PROMPT);
    think(&turn, "I should delete it");
    talk.tui.wait_for_text("I should delete it");
    talk.tui.type_keys(ESCAPE_TWICE);
    talk.tui.wait_for_text("Cancelled");
    turn.assert_cut_off();
    talk.ask("again").finish(DONE);
    talk.compare_both();
}

#[test]
fn a_stop_in_a_call_that_is_written() {
    let mut talk = Talk::new("stopped-writing", YOLO);
    let turn = talk.ask(PROMPT);
    think(&turn, "a file it is");
    turn.say("I do it");
    turn.begin_call("write", "{\"content\": \"half of");
    talk.tui.wait_for_text("write");
    talk.tui.type_keys(ESCAPE_TWICE);
    talk.tui.wait_for_text("Cancelled");
    turn.assert_cut_off();
    talk.ask("again").finish(DONE);
    // What it says depends on whether the stop or the record of the turn comes first.
    talk.wait_for_row("failed  write");
    talk.compare_both();
}

#[test]
fn an_answer_that_fails_after_some_text() {
    const REASON: &str = "no more for you";
    let mut talk = Talk::new("failed-writing", YOLO);
    let turn = talk.ask(PROMPT);
    think(&turn, "this may take long");
    turn.say("half of an answer");
    talk.tui.wait_for_text("half of an answer");
    let error = json!({ "error": { "message": REASON, "code": 400 } });
    turn.reply.send(format!("data: {error}\n\n")).unwrap();
    talk.tui.wait_for_text(REASON);
    talk.ask("again").finish(DONE);
    talk.compare_both();
}

#[test]
fn thoughts_without_an_answer() {
    let mut talk = Talk::new("only-thoughts", YOLO);
    let turn = talk.ask(PROMPT);
    think(&turn, "nothing to say");
    turn.finish("");
    talk.tui.wait_for_text("nothing to say");
    talk.tui.wait_for_frame(WORKS, false);
    talk.ask("again").finish(DONE);
    talk.compare_both();
}

fn fails_in_text(talk: &mut Talk) {
    const REASON: &str = "no more for you";
    let turn = talk.ask(PROMPT);
    think(&turn, "this may take long");
    turn.say("half of an answer");
    talk.tui.wait_for_text("half of an answer");
    let error = json!({ "error": { "message": REASON, "code": 400 } });
    turn.reply.send(format!("data: {error}\n\n")).unwrap();
    talk.tui.wait_for_text(REASON);
}

fn has_only_thoughts(talk: &mut Talk) {
    let turn = talk.ask(PROMPT);
    think(&turn, "nothing to say");
    turn.finish("");
    talk.tui.wait_for_text("nothing to say");
}

fn is_stopped_in_text(talk: &mut Talk) {
    let turn = talk.ask(PROMPT);
    think(&turn, "I should delete it");
    turn.say("half of an ans");
    talk.tui.wait_for_text("half of an ans");
    talk.tui.type_keys(ESCAPE_TWICE);
    talk.tui.wait_for_text("Cancelled");
    turn.assert_cut_off();
    talk.wait_for_row("        Cancelled");
}

fn is_stopped_in_a_call(talk: &mut Talk) {
    let turn = talk.ask(PROMPT);
    think(&turn, "a file it is");
    turn.say("I write it now");
    turn.begin_call("write", "{\"content\": \"half of");
    talk.tui.wait_for_text("write");
    talk.tui.type_keys(ESCAPE_TWICE);
    talk.tui.wait_for_text("Cancelled");
    turn.assert_cut_off();
    talk.wait_for_row("failed  write");
}

/// The new answer takes the place of all that there is of the old one, whatever has a record of it. All have
/// the same list, without a word of that.
#[test_case(fails_in_text ; "that_failed")]
#[test_case(has_only_thoughts ; "of_thoughts_only")]
#[test_case(is_stopped_in_text ; "that_was_stopped")]
#[test_case(is_stopped_in_a_call ; "that_was_stopped_in_a_call")]
fn a_new_answer_replaces_one(first: fn(&mut Talk)) {
    let mut talk = Talk::new("resent", YOLO);
    first(&mut talk);
    let before = talk.shown_at_rest();
    let turn = talk.ask(RESEND);
    think(&turn, "this time");
    talk.tui.wait_for_text("this time");
    let shown = talk.shown();
    assert!(shown.starts_with(&before), "there is no other one: {shown}");
    turn.finish(DONE);
    talk.compare_both();
}

fn is_answered(talk: &mut Talk) {
    talk.ask(PROMPT).finish("the first answer");
}

/// It took the place of the answer before all the same, and what the user saw of it stays.
#[test_case(is_answered, "", false ; "in_its_thoughts")]
#[test_case(is_answered, "half of the next", false ; "in_its_text")]
#[test_case(is_answered, "half of the next", true ; "in_a_call")]
#[test_case(is_stopped_in_a_call, "", false ; "in_its_thoughts_after_a_stop_in_a_call")]
#[test_case(is_stopped_in_a_call, "half of the next", true ; "in_a_call_after_a_stop_in_a_call")]
fn a_resend_that_is_stopped(first: fn(&mut Talk), text: &str, has_call: bool) {
    const THOUGHT: &str = "on second thought";
    let mut talk = Talk::new("resent", YOLO);
    first(&mut talk);
    talk.shown_at_rest();
    let turn = talk.ask(RESEND);
    think(&turn, THOUGHT);
    talk.tui.wait_for_text(THOUGHT);
    if !text.is_empty() {
        turn.say(text);
        talk.tui.wait_for_text(text);
    }
    if has_call {
        turn.begin_call("read", "{\"path\": \"half of");
        talk.tui.wait_for_text("read");
    }
    talk.tui.type_keys(ESCAPE_TWICE);
    turn.assert_cut_off();
    talk.ask("and then").finish(DONE);
    talk.tui.wait_for_text(DONE);
    talk.tui.wait_for_frame(WORKS, false);
    let expected = [
        (THOUGHT, 1),
        ("half of the next", usize::from(!text.is_empty())),
        ("read", usize::from(has_call)),
        ("Cancelled", 1),
        ("first answer", 0),
        ("write", 0),
    ];
    // The file may lag behind the screen.
    let deadline = Instant::now() + HANG_GUARD;
    loop {
        let shown = talk.shown();
        let found = expected.map(|(of, _)| (of, shown.matches(of).count()));
        if found == expected {
            return;
        }
        assert!(Instant::now() < deadline, "{found:?} in\n{shown}");
        thread::sleep(OFTEN);
    }
}

/// And another try takes the place of both.
#[test_case(false, "resend-failed" ; "that_fails")]
#[test_case(true, "resent" ; "that_fails_and_then_works")]
fn a_resend(is_tried_again: bool, list: &'static str) {
    const REFUSED: &str = "400";
    let mut talk = Talk::new(list, YOLO);
    is_stopped_in_text(&mut talk);
    let before = talk.shown_at_rest();
    talk.home.provider.refuse_next(400);
    talk.write(RESEND);
    talk.tui.wait_for_text(REFUSED);
    assert!(talk.shown().starts_with(&before), "{}", talk.shown());
    if is_tried_again {
        talk.tui.wait_for_frame(WORKS, false);
        let turn = talk.ask(RESEND);
        think(&turn, "this time");
        turn.finish(DONE);
    } else {
        talk.ask("then not").finish(DONE);
    }
    talk.compare_both();
}

#[test]
fn a_stop_in_a_call() {
    let mut talk = Talk::new("stopped-call", YOLO);
    let call = json!({ "command": SLEEPS });
    talk.ask(PROMPT).call("bash", &call);
    talk.tui.wait_for_text(SLEEPS_SAYS);
    talk.tui.type_keys(ESCAPE_TWICE);
    talk.tui.wait_for_text("Cancelled");
    talk.ask("and then").finish(DONE);
    talk.compare_both();
}

#[test]
fn what_waited_for_a_stopped_turn_and_what_is_typed_then_are_two_lines() {
    const WAITED: &str = "queued B";
    const TYPED: &str = "do this instead";
    let mut talk = Talk::new("waited", YOLO);
    let turn = talk.ask(PROMPT);
    talk.write(WAITED);
    let waits = |frame: &[u8]| {
        let mut rows = rows(frame).into_iter();
        rows.any(|row| row.contains("queued B - "))
    };
    talk.tui.wait_until("the message to wait", waits);
    talk.tui.type_keys(ESCAPE_TWICE);
    turn.assert_cut_off();
    talk.tui
        .wait_until("the message to come back", |frame| !waits(frame));
    talk.tui.wait_for_text(WAITED);
    let turn = talk.ask(TYPED);
    let sent = format!("{WAITED}\\n{TYPED}\"");
    assert!(turn.request.contains(&sent), "{}", turn.request);
    turn.finish(DONE);
}

#[test]
fn a_makima_that_died_in_a_call() {
    let mut talk = Talk::new("died", YOLO);
    let call = json!({ "command": SLEEPS });
    talk.ask(PROMPT).call("bash", &call);
    talk.tui.wait_for_text(SLEEPS_SAYS);
    let talk = talk.dies();
    talk.next_turn().finish(DONE);
    talk.compare_both();
}

/// The question that was open is asked again, and is one call.
#[test]
fn a_makima_that_died_in_a_question() {
    let mut talk = Talk::new("died-in-a-question", YOLO);
    talk.ask(PROMPT).call("question", &a_question());
    talk.tui.wait_for_text("the right one");
    let mut talk = talk.dies_to("the right one");
    talk.compare("asked");
    until_turn(&talk.home, &mut talk.tui, ENTER).finish(DONE);
    talk.compare_both();
}

/// The steps have no result of their own then.
#[test]
fn a_makima_that_died_in_a_batch() {
    let mut talk = Talk::new("died-in-a-batch", YOLO);
    let command = json!({ "command": SLEEPS, "description": "takes a while" });
    let call = json!({ "tool": "bash", "parameters": command });
    talk.ask(PROMPT)
        .call("batch", &json!({ "tool_calls": [call] }));
    talk.tui.wait_for_text(SLEEPS_SAYS);
    let session = only_session(&talk.home);
    let store = store(&talk.home);
    poll_until("the step to be saved", || {
        let records = store.load_all(&session).unwrap();
        let parent = "\"parent\":\"call_1\"";
        records.iter().any(|record| record.payload.contains(parent))
    });
    let talk = talk.dies();
    talk.next_turn().finish(DONE);
    talk.compare_both();
}

#[test]
fn a_turn_that_fails() {
    let mut talk = Talk::new("failed", YOLO);
    talk.home.provider.refuse_next(400);
    talk.write(PROMPT);
    talk.tui.wait_for_text("400");
    talk.answered("again", ANSWER);
    talk.home.provider.refuse_next(500);
    talk.ask("a busy one").finish(DONE);
    talk.compare_both();
}

fn plan(scenario: &'static str) -> Talk {
    let mut talk = Talk::new(scenario, YOLO);
    talk.answered(PROMPT, ANSWER);
    talk.tui.type_keys(SHIFT_TAB);
    talk.tui.wait_for_text("[PLAN]");
    let turn = talk.ask("think first");
    let plan = json!({ "content": "# First the tests", "path": plan_path(&turn.request) });
    turn.call("write", &plan);
    talk.next_turn().finish("it is written");
    talk.tui.wait_for_text("Plan complete");
    talk.tui.wait_for_frame(TOO_EARLY, false);
    talk.compare("written");
    talk
}

#[test]
#[cfg_attr(
    target_os = "macos",
    ignore = "macOS has homes below /private/tmp, and the row of a plan with a long name is then longer than the lists, which were written with homes in /tmp"
)]
fn a_plan() {
    let mut talk = plan("plan");
    for _ in 0..2 {
        talk.tui.type_keys(DOWN);
    }
    until_turn(&talk.home, &mut talk.tui, ENTER).finish(DONE);
    talk.compare_both();
}

#[test]
#[cfg_attr(
    target_os = "macos",
    ignore = "macOS has homes below /private/tmp, and the row of a plan with a long name is then longer than the lists, which were written with homes in /tmp"
)]
fn a_plan_in_a_new_session() {
    let mut talk = plan("plan-anew");
    talk.tui.type_keys(DOWN);
    until_turn(&talk.home, &mut talk.tui, ENTER).finish(DONE);
    talk.tui.wait_for_text(DONE);
    talk.compare("live");
}

/// Has makima show what it can go back to. The worker refuses that until the turn before it is saved, which
/// no screen shows, so the user tries again.
pub(super) fn looks_back(tui: &mut Tui) {
    const CHOICE: &str = "Current context";
    const REFUSED: &str = "the agent is not idle";
    let is_refused = Cell::new(true);
    // An answer is on screen before its turn ends, and until then the keys would stop the turn.
    tui.wait_for_frame(WORKS, false);
    while is_refused.get() {
        tui.type_keys(ESCAPE_TWICE);
        tui.wait_until("what to go back to", |frame| {
            let shown = String::from_utf8_lossy(frame);
            is_refused.set(!shown.contains(CHOICE));
            shown.contains(CHOICE) || shown.contains(REFUSED)
        });
        if is_refused.get() {
            tui.wait_for_frame(REFUSED, false);
        }
    }
}

#[test]
fn going_back() {
    let mut talk = Talk::new("back", YOLO);
    talk.answered(PROMPT, ANSWER);
    talk.answered("something else", "another answer");
    looks_back(&mut talk.tui);
    talk.tui.type_keys(ENTER);
    talk.tui.wait_for_text("Rewound");
    talk.tui.type_keys(CLEAR_FIELD);
    talk.ask("yet another").finish(DONE);
    talk.compare_both();
}

#[test]
fn a_message_that_waits() {
    let mut talk = Talk::new("queued", YOLO);
    let turn = talk.ask(PROMPT);
    talk.write("one that waits");
    talk.tui.wait_until("the message to wait", |frame| {
        let mut rows = rows(frame).into_iter();
        rows.any(|row| row.contains("one that waits - "))
    });
    turn.call("bash", &json!({ "command": "echo between" }));
    talk.next_turn().finish(DONE);
    talk.compare_both();
}

#[test]
fn what_the_agent_asks() {
    let mut talk = Talk::new("asks", "");
    let call = json!({ "command": "echo hello" });
    talk.ask(PROMPT).call("bash", &call);
    talk.tui.wait_for_text("defer, keep typing");
    talk.tui.wait_for_frame(TOO_EARLY, false);
    talk.tui.type_keys(b"n");
    talk.tui.wait_for_text("guidance");
    let turn = until_turn(&talk.home, &mut talk.tui, ENTER);
    turn.call("question", &a_question());
    talk.tui.wait_for_text("the right one");
    until_turn(&talk.home, &mut talk.tui, ENTER).finish(DONE);
    talk.compare_both();
}

#[test]
fn thoughts_and_no_answer() {
    let mut talk = Talk::new("thoughts", YOLO);
    talk.ask(PROMPT).finish("");
    let turn = talk.ask("go on");
    think(&turn, "first thought");
    turn.say("first part");
    talk.tui.wait_for_text("first part");
    think(&turn, "second thought");
    turn.finish(DONE);
    talk.compare_both();
}

#[test]
fn pictures() {
    let mut talk = Talk::on("pictures", YOLO, Home::let_it_see);
    let picture = talk.home.place.project().join("pixel.png");
    fs::write(&picture, PICTURE).unwrap();
    let pasted = format!("\x1b[200~{}\x1b[201~", picture.display());
    talk.tui.type_keys(pasted.as_bytes());
    talk.tui.wait_for_text("[Image 1]");
    let turn = talk.ask("look");
    turn.call("view_image", &json!({ "path": picture }));
    talk.next_turn().finish(DONE);
    talk.compare_both();
}

#[test]
fn a_post_of_a_plugin() {
    const TELLS: &str = r#"makima.setup({ always_yolo = true })
makima.api.register_command({
  name = "tell", tui_only = true, description = "Tells",
  handler = function(_, ctx)
    makima.ui.post(ctx, "a warning", { level = "warn" })
  end,
})"#;
    let mut talk = Talk::new("post", TELLS);
    talk.answered(PROMPT, ANSWER);
    talk.write("/tell");
    talk.tui.wait_for_text("a warning");
    talk.ask("go on").finish(DONE);
    talk.compare_both();
}

#[test_case("- a\n+ b\n", true ; "all_of_it")]
#[test_case("- a\n", true ; "without_what_is_there_by_chance")]
#[test_case("+ b\n", false ; "without_a_listed_one")]
#[test_case("- a\n+ b\n+ c\n", false ; "with_one_more")]
#[test_case("+ b\n- a\n", false ; "in_another_order")]
fn a_difference_is_listed(found: &str, expected: bool) {
    assert_eq!(is_listed(found, "- a\n? + b\n"), expected);
}
