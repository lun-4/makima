//! The ukai TUI in a real terminal, with threads on this machine and another
//! one.

use test_case::test_case;
use ukai_daemon::{NOT_STARTED, in_words};

use super::super::rc::{ENTER, ESCAPE, INTERRUPT, MODEL_ARG, open_attached};
use super::super::terminal::Tui;
use super::both::rows;
use super::waiting::{self, Screen};
use super::*;

const TAB: &[u8] = b"\t";
const SHIFT_TAB: &[u8] = b"\x1b[Z";
/// As newer terminals send it. Two plain ones together are a single key.
const ESCAPE_TWICE: &[u8] = b"\x1b[27u\x1b[27u";
const DOWN: &[u8] = b"\x1b[B";
const LEAVE: &[u8] = b"\x1bq";
const AGENTS: &[u8] = b"\x18";
/// On the row above a thread, while it is connected.
pub(super) const BACK: &str = "Alt+Q";
const NOT_CONNECTED: &str = "not connected";
pub(super) const TOO_EARLY: &str = "one moment...";
const PERMISSION_TITLE: &str = " Permission Required ";
/// Only below the list of threads.
const LIST: &str = " delete";
/// A thread in the list that has no message yet.
const NOTHING_SAID: &str = "(nothing said yet)";
/// Of a box, on each row of it.
const BORDER: char = '│';

/// The TUI of {machine}, started in its project folder.
pub(super) fn open(machine: &Machine) -> Tui {
    let mut command = machine.home.command();
    command.env("TERM", "xterm-256color").arg("ukai");
    Tui::open(command)
}

fn quit(mut tui: Tui) {
    tui.wait_for_text(LIST);
    tui.type_keys(b"q");
    assert!(tui.wait().success());
}

/// Whether {frame} has {text}, also where a box wrapped it.
fn says(frame: &[u8], text: &str) -> bool {
    let rows = rows(frame);
    let words = rows.iter().flat_map(|row| row.split([' ', BORDER]));
    let words: Vec<_> = words.filter(|word| !word.is_empty()).collect();
    words.join(" ").contains(text)
}

/// Before the copy goes, the machine with it says what is only there.
#[test]
fn removing_a_copy_names_what_is_only_there() {
    let (mut desk, mut laptop) = pair();
    let copy = copy_with_work(&mut desk, &mut laptop);
    let mut tui = open(&laptop);
    tui.wait_for_text(LIST);
    tui.type_keys(b"2");
    tui.wait_for_text(&copy.display().to_string());
    tui.type_keys(DOWN);
    tui.type_keys(DOWN);
    tui.type_keys(b"x");
    let work = in_words(1, 1);
    tui.wait_until(&work, |frame| says(frame, &work));
    tui.type_keys(b"y");
    tui.wait_for_text("Removed the copy");
    assert!(!copy.exists());
    drop(tui);
    desk.stop();
    laptop.stop();
}

/// It was revoked by mistake, and the screen says how it comes back without losing what it knew.
#[test]
fn a_revoked_machine_that_enrolls_again_is_told_how_it_comes_back() {
    let (mut desk, laptop) = pair();
    desk.ask::<Value>(&Request::RevokeNode {
        node: laptop.node.clone(),
        keep_nodes: Vec::new(),
        decline_revocations: Vec::new(),
    });
    let Invitation { ticket, .. } = desk.ask(&Request::Invite {});
    let mut tui = open(&laptop);
    tui.wait_for_text(LIST);
    tui.type_keys(b"3");
    tui.type_keys(b"e");
    tui.wait_for_text("Join your other machines");
    tui.type_keys(ticket.as_bytes());
    tui.type_keys(ENTER);
    tui.wait_for_text("ukai.db.revoked");
    drop(tui);
    desk.stop();
    laptop.stop();
}

/// The list shows a thread whose project never comes, so the user may want to stop it.
#[test]
fn a_thread_that_waits_for_its_project_is_not_stopped_but_deleted() {
    let (mut desk, mut laptop) = pair();
    let project = desk.add_project("app");
    laptop.wait_for("the project", |laptop| {
        (!laptop.projects().is_empty()).then_some(())
    });
    let root = laptop.home.place.0.join("projects");
    let _ = fs::remove_dir_all(&root);
    // Nothing can be unpacked into a file, so the thread waits until it is deleted.
    fs::write(&root, "").unwrap();
    let new = New {
        project: Some(project.id),
        confirmed: true,
        ..on(&laptop.node)
    };
    let started = laptop.start(new).unwrap();
    let mut tui = open(&laptop);
    tui.wait_for_text(NOTHING_SAID);
    tui.type_keys(b"s");
    tui.wait_for_text("Stop the thread?");
    tui.type_keys(b"y");
    tui.wait_for_text(NOT_STARTED);
    tui.type_keys(b"d");
    tui.wait_for_text("Delete the thread?");
    tui.type_keys(b"y");
    laptop.wait_for("the thread to go", |laptop| {
        let threads = laptop.threads();
        threads
            .iter()
            .all(|thread| thread.id != started.thread)
            .then_some(())
    });
    drop(tui);
    desk.stop();
    laptop.stop();
}

/// Lists the threads of two machines and uses one on the other: replay, a
/// message, permission, another client that answers, and a link that breaks.
#[test]
fn pm_tui_remote() {
    let (mut desk, mut laptop) = pair();
    let mut new = on(&desk.node);
    new.prompt = Some(PROMPT.to_owned());
    let id = laptop.start(new).unwrap().thread;
    let turn = desk.home.provider.next_turn();
    let mut tui = open(&laptop);
    tui.wait_for_text(PROMPT);
    tui.wait_for_text("working");
    tui.type_keys(ENTER);
    tui.wait_for_text(BACK);
    turn.finish(ANSWER);
    tui.wait_for_text(ANSWER);

    tui.type_keys(b"and now?");
    tui.type_keys(ENTER);
    let turn = desk.home.provider.next_turn();
    assert!(turn.request.contains("and now?"));
    turn.call("bash", &json!({ "command": "true" }));
    tui.wait_for_text(PERMISSION_TITLE);
    tui.wait_for_frame(TOO_EARLY, false);
    tui.type_keys(b"y");
    let turn = desk.home.provider.next_turn();
    turn.call("bash", &json!({ "command": "echo again" }));
    tui.wait_for_text(PERMISSION_TITLE);
    let mut near = desk.follow(&desk.node, &id, "desk");
    let (asked, params) = near.wait_method(PERMISSION);
    near.thread.answer(asked.unwrap(), &allow(&params)).unwrap();
    tui.wait_for_text("answered on desk");
    let turn = desk.home.provider.next_turn();

    desk.host.daemon.set_reachable(false);
    tui.wait_for_text(NOT_CONNECTED);
    turn.finish("said meanwhile");
    desk.host.wait_idle(&id);
    desk.host.daemon.set_reachable(true);
    tui.wait_for_text("said meanwhile");
    tui.wait_for_text(BACK);

    // Leaving stops nothing, also in the middle of a turn.
    tui.type_keys(b"one more");
    tui.type_keys(ENTER);
    let turn = desk.home.provider.next_turn();
    tui.type_keys(LEAVE);
    tui.wait_for_text(LIST);
    turn.finish("the end");
    near.wait_record("the end");
    drop(near);
    quit(tui);
    assert_eq!(desk.threads().len(), 1);
    desk.stop();
    laptop.stop();
}

/// The worker still looks at the references in the message. The core stays until the worker has it,
/// and what is only written waits as the draft of the thread, also for the next TUI.
#[test]
fn a_message_goes_out_after_the_thread_was_left_and_a_draft_stays() {
    let mut desk = Machine::new();
    let go = desk.home.place.0.join("go");
    desk.home.set_init(&format!(
        "makima.api.register_expander('slow', function()
            while not makima.fs.read('{}') do makima.async.sleep(20) end
            return 'released'
        end)",
        go.display()
    ));
    let new = New {
        prompt: Some(PROMPT.to_owned()),
        ..New::default()
    };
    desk.start(new).unwrap();
    desk.home.provider.next_turn().finish(ANSWER);
    let mut tui = open(&desk);
    tui.wait_for_text(PROMPT);
    tui.type_keys(ENTER);
    tui.wait_for_text(BACK);
    tui.wait_for_text(ANSWER);
    tui.type_keys(b"@slow:x remember");
    tui.type_keys(ENTER);
    tui.wait_for_text("on its way");
    tui.type_keys(b"not yet");
    tui.wait_for_text("not yet");
    tui.type_keys(LEAVE);
    tui.wait_for_text(LIST);
    fs::write(&go, "").unwrap();
    let turn = desk.home.provider.next_turn();
    assert!(turn.request.contains("released remember"));
    turn.finish("it is remembered");
    quit(tui);

    let mut tui = open(&desk);
    tui.wait_for_text(PROMPT);
    tui.type_keys(ENTER);
    tui.wait_for_text("it is remembered");
    tui.wait_for_text("not yet");
    tui.type_keys(LEAVE);
    quit(tui);
    desk.stop();
}

/// The worker has the command for a moment, and the old thread is on screen until then.
#[test_case(b"/new\rand then this\r" ; "typed")]
#[test_case(b"/clear\r\x1b[200~and then this\x1b[201~\r" ; "pasted")]
fn what_comes_with_new_reaches_no_old_thread(keys: &[u8]) {
    const LATER: &str = "and then this";
    const OF_ANOTHER: &str = "of another client";
    let mut desk = Machine::new();
    let new = |prompt: &str| New {
        prompt: Some(prompt.to_owned()),
        ..New::default()
    };
    let old = desk.start(new(PROMPT)).unwrap().thread;
    desk.home.provider.next_turn().finish(ANSWER);
    let mut tui = open(&desk);
    tui.wait_for_text(PROMPT);
    tui.type_keys(ENTER);
    tui.wait_for_text(ANSWER);
    desk.host.wait_idle(&old);

    tui.type_keys(keys);

    let is_there = |frame: &[u8]| {
        let rows = rows(frame);
        let has = |text: &str| rows.iter().any(|row| row.contains(text));
        has("Machine") && has(LATER)
    };
    tui.wait_until("the form with the message", is_there);
    assert_eq!(desk.threads().len(), 1);
    // The next request of all would be the message, if it had gone out.
    desk.start(new(OF_ANOTHER)).unwrap();
    let turn = desk.home.provider.next_turn();
    assert!(turn.request.contains(OF_ANOTHER) && !turn.request.contains(LATER));
    turn.finish(ANSWER);
    drop(tui);
    desk.stop();
}

/// Closing the terminal or `kill` ends only the TUI. The thread works on, and what was typed is
/// there in the next one.
#[test]
fn a_signal_ends_the_tui_and_no_thread() {
    const TYPED: &str = "half a thought";
    let mut desk = Machine::new();
    let new = New {
        prompt: Some(PROMPT.to_owned()),
        ..New::default()
    };
    let id = desk.start(new).unwrap().thread;
    let turn = desk.home.provider.next_turn();
    let mut tui = open(&desk);
    tui.wait_for_text(PROMPT);
    tui.type_keys(ENTER);
    tui.wait_for_text(BACK);
    tui.type_keys(TYPED.as_bytes());
    tui.wait_for_text(TYPED);
    signal(tui.child.id(), libc::SIGTERM);
    assert_eq!(tui.wait().code(), Some(128 + libc::SIGTERM));

    turn.finish(ANSWER);
    desk.host.wait_idle(&id);
    let mut tui = open(&desk);
    tui.wait_for_text(PROMPT);
    tui.type_keys(ENTER);
    tui.wait_for_text(ANSWER);
    tui.wait_for_text(TYPED);
    tui.type_keys(LEAVE);
    quit(tui);
    desk.stop();
}

/// What a session of makima can, a thread can as well: these need the core and the worker together.
#[test]
fn a_thread_has_all_that_a_session_has() {
    const LEARNED: &str = "learned";
    let mut desk = Machine::new();
    desk.home.set_init(
        "makima.setup({ always_yolo = true })
        makima.api.register_completion_source('note', {
            get_items = function() return {
                { label = 'note:shopping', kind = 'note', insertion = '@note:shopping' },
            } end,
        })
        makima.api.register_expander('note', function() return 'milk and bread' end)",
    );
    let new = New {
        prompt: Some(PROMPT.to_owned()),
        ..New::default()
    };
    desk.start(new).unwrap();
    desk.home.provider.next_turn().finish(ANSWER);
    let mut tui = open(&desk);
    tui.wait_for_text(PROMPT);
    tui.type_keys(ENTER);
    tui.wait_for_text(ANSWER);

    // A command beside the agent, which reads of it with the next message.
    tui.type_keys(b"!echo $((40 + 2)) apples");
    tui.type_keys(ENTER);
    tui.wait_for_text("42 apples");
    // What plugins offer behind an `@`.
    tui.type_keys(b"buy @note:sh");
    tui.wait_for_text("note:shopping");
    tui.type_keys(TAB);
    tui.type_keys(ENTER);
    let turn = desk.home.provider.next_turn();
    for part in ["42 apples", "buy milk and bread"] {
        assert!(turn.request.contains(part), "{part}: {}", turn.request);
    }
    turn.finish(LEARNED);
    tui.wait_for_text(LEARNED);

    // A question that the conversation does not get to know.
    tui.type_keys(b"/btw why bread?");
    tui.type_keys(ENTER);
    let question = desk.home.provider.next_turn();
    assert!(question.request.contains("why bread?"));
    question.finish("because of the milk");
    tui.wait_for_text("because of the milk");
    tui.type_keys(ESCAPE);
    tui.wait_for_frame("because of the milk", false);

    tui.type_keys(SEARCH);
    tui.type_keys(b"learned");
    tui.wait_for_text(" Search ");
    tui.type_keys(ESCAPE);
    tui.wait_for_frame(" Search ", false);
    tui.type_keys(b"/mcp");
    tui.type_keys(ENTER);
    tui.wait_for_text("No MCP servers are configured");
    tui.type_keys(ESCAPE);
    tui.wait_for_frame("No MCP servers are configured", false);
    tui.type_keys(b"/login");
    tui.type_keys(ENTER);
    tui.wait_for_text(" Log in ");
    tui.type_keys(ESCAPE);
    tui.wait_for_frame(" Log in ", false);

    // Back to before the shopping.
    // The second one has to come soon, however slow the machine is.
    tui.type_keys(ESCAPE_TWICE);
    // The prompts come after the dialog.
    tui.wait_for_text("Current context");
    tui.type_keys(ENTER);
    tui.wait_for_frame(LEARNED, false);
    tui.wait_for_text(&format!("{IN_FIELD}buy"));
    tui.type_keys(LEAVE);
    quit(tui);
    desk.stop();
}

/// The window of a plugin is that of the thread, so whoever looks at it sees the answer of `/btw`,
/// scrolls in it, and closes it.
#[test]
fn a_plugin_answers_in_its_window_for_every_tui() {
    const QUESTION: &str = "Q: why bread?";
    const WHEEL_UP: &[u8] = b"\x1b[<64;60;20M";
    const CLICK_IN_THE_CORNER: &[u8] = b"\x1b[<0;1;3M\x1b[<0;1;3m";
    const LAST: &str = "item 60";
    let mut desk = Machine::new();
    let new = New {
        prompt: Some(PROMPT.to_owned()),
        ..New::default()
    };
    desk.start(new).unwrap();
    let turn = desk.home.provider.next_turn();
    let mut tuis = [open(&desk), open(&desk)];
    for tui in &mut tuis {
        tui.wait_for_text(PROMPT);
        tui.type_keys(ENTER);
        tui.wait_for_text(BACK);
    }
    let [tui, other] = &mut tuis;
    tui.type_keys(b"/btw why bread?");
    tui.type_keys(ENTER);
    let question = desk.home.provider.next_turn();
    assert!(question.request.contains("why bread?") && question.request.contains(PROMPT));
    tui.wait_for_text(QUESTION);
    other.wait_for_text(QUESTION);
    let rows: String = (1..=60).map(|row| format!("- item {row}\n")).collect();
    question.say(&rows);
    tui.wait_for_text(LAST);
    other.wait_for_text(LAST);

    for _ in 0..3 {
        tui.type_keys(WHEEL_UP);
    }
    tui.wait_for_frame(LAST, false);
    question.say("- the end\n");
    tui.wait_for_frame("the end", false);
    tui.type_keys(CLICK_IN_THE_CORNER);
    tui.wait_for_frame(" /btw ", false);
    other.wait_for_frame(" /btw ", false);
    question.assert_cut_off();

    turn.finish(ANSWER);
    tui.wait_for_text(ANSWER);
    for mut tui in tuis {
        tui.type_keys(LEAVE);
        quit(tui);
    }
    desk.stop();
}

/// What the bars get to know comes from the core, and what a batch does from its records.
#[test]
fn a_subagent_has_its_path_and_a_batch_lists_its_calls() {
    const TASK: &str = "look around";
    const PATH: &str = "Main \u{203a} a scout";
    let mut desk = Machine::new();
    let go = desk.home.place.0.join("go");
    desk.home.set_init(YOLO);
    let new = New {
        prompt: Some(PROMPT.to_owned()),
        ..New::default()
    };
    desk.start(new).unwrap();
    let turn = desk.home.provider.next_turn();
    turn.call(
        "task_spawn",
        &json!({ "description": "a scout", "prompt": TASK }),
    );
    let [scout, main] = [(); 2].map(|()| desk.home.provider.next_turn());
    let (scout, main) = match scout.request.contains(PROMPT) {
        true => (main, scout),
        false => (scout, main),
    };
    main.finish(ANSWER);
    let command = until_there(&go.display().to_string());
    scout.call(
        "batch",
        &json!({ "tool_calls": [
            { "tool": "bash", "parameters": { "command": "true" } },
            { "tool": "bash", "parameters": { "command": command } },
        ] }),
    );
    let shows = |tui: &mut Tui, text: &str| {
        let is_there = |frame: &[u8]| rows(frame).iter().any(|row| row.contains(text));
        tui.wait_until(text, is_there);
    };
    let mut tui = open(&desk);
    tui.wait_for_text(PROMPT);
    tui.type_keys(ENTER);
    tui.wait_for_text(ANSWER);
    tui.type_keys(AGENTS);
    tui.wait_for_text(" Tasks ");
    tui.type_keys(DOWN);
    tui.type_keys(ENTER);
    shows(&mut tui, PATH);
    shows(&mut tui, "true (1 lines)");
    shows(&mut tui, "Waiting for output");
    fs::write(&go, "").unwrap();
    desk.home.provider.next_turn().finish("nothing there");
    tui.wait_for_text("nothing there");
    tui.type_keys(LEAVE);
    quit(tui);
    desk.stop();
}

/// The agent writes a plan, and the user has it implemented.
#[test]
fn a_plan_is_implemented_from_the_tui() {
    let mut desk = Machine::new();
    desk.home.set_init(YOLO);
    let new = New {
        prompt: Some(PROMPT.to_owned()),
        ..New::default()
    };
    desk.start(new).unwrap();
    desk.home.provider.next_turn().finish(ANSWER);
    let mut tui = open(&desk);
    tui.wait_for_text(PROMPT);
    tui.type_keys(ENTER);
    tui.wait_for_text(ANSWER);
    tui.type_keys(SHIFT_TAB);
    tui.wait_for_text("[PLAN]");
    tui.type_keys(b"think first");
    tui.type_keys(ENTER);
    let turn = desk.home.provider.next_turn();
    let path = plan_path(&turn.request).to_owned();
    turn.call(
        "write",
        &json!({ "path": path, "content": "# First the tests" }),
    );
    desk.home.provider.next_turn().finish("it is written");
    tui.wait_for_text("Implement plan");
    tui.wait_for_text("First the tests");
    tui.wait_for_frame(TOO_EARLY, false);
    tui.type_keys(DOWN);
    tui.type_keys(ENTER);
    let turn = desk.home.provider.next_turn();
    assert!(turn.request.contains("First the tests"));
    turn.finish("it is implemented");
    tui.wait_for_text("it is implemented");
    tui.wait_for_frame("Implement plan", false);
    tui.type_keys(LEAVE);
    quit(tui);
    desk.stop();
}

/// The question goes to every client, and its form is the one of the makima TUI.
#[test]
fn a_question_is_answered_in_the_tui() {
    let mut desk = Machine::new();
    let new = New {
        prompt: Some(PROMPT.to_owned()),
        ..New::default()
    };
    desk.start(new).unwrap();
    let mut tui = open(&desk);
    tui.wait_for_text(PROMPT);
    tui.type_keys(ENTER);
    tui.wait_for_text(BACK);
    let turn = desk.home.provider.next_turn();
    turn.call("question", &a_question());
    tui.wait_for_text(QUESTION_TEXT);
    tui.wait_for_frame(TOO_EARLY, false);
    tui.type_keys(ENTER);
    let turn = desk.home.provider.next_turn();
    assert!(turn.request.contains("left"));
    turn.finish(ANSWER);
    tui.wait_for_text(ANSWER);
    tui.type_keys(LEAVE);
    quit(tui);
    desk.stop();
}

/// The form asks the daemon where a message goes, and shows it.
#[test]
fn routing() {
    let (mut desk, mut laptop) = pair();
    desk.add_project("app");
    laptop.wait_for("the project", |laptop| {
        (!laptop.projects().is_empty()).then_some(())
    });
    let mut tui = open(&laptop);
    tui.wait_for_text(LIST);
    tui.type_keys(b"n");
    tui.wait_for_text("no project, an empty folder");
    tui.type_keys(b"look at @project:app this");
    tui.wait_for_text("primary");
    tui.type_keys(ENTER);
    let turn = desk.home.provider.next_turn();
    assert!(turn.request.contains("look at this") && !turn.request.contains("@project"));
    turn.finish(ANSWER);
    // The thread opens by itself, and says for good where it is.
    tui.wait_for_text(ANSWER);
    tui.wait_for_text("app on");
    tui.type_keys(LEAVE);

    // The other machine of the two gets a copy first.
    tui.wait_for_text(LIST);
    tui.type_keys(b"n");
    tui.type_keys(b"@project:app run it here");
    tui.wait_for_text("primary");
    tui.type_keys(TAB);
    tui.type_keys(TAB);
    tui.type_keys(ENTER);
    let nodes: Vec<NodeInfo> = laptop.ask(&Request::ListNodes {});
    let here = nodes.iter().position(|node| node.this).unwrap();
    for _ in 0..here {
        tui.type_keys(DOWN);
    }
    tui.type_keys(ENTER);
    tui.wait_for_text("will copy");
    tui.type_keys(ENTER);
    let turn = laptop.home.provider.next_turn();
    assert!(turn.request.contains("run it here"));
    turn.finish(ANSWER);
    tui.wait_for_text(ANSWER);
    tui.type_keys(LEAVE);
    quit(tui);
    assert_eq!(laptop.projects()[0].copies.len(), 1);
    desk.stop();
    laptop.stop();
}

/// Started in a folder that nobody knows, it offers to add it.
#[test]
fn project_lifecycle() {
    let mut desk = Machine::new();
    fs::write(desk.home.place.project().join("file"), "").unwrap();
    let mut tui = open(&desk);
    tui.wait_for_text("is not a project yet");
    tui.type_keys(b"a");
    let added = desk.wait_for("the project", |desk| desk.projects().pop());
    assert_eq!(
        Path::new(&added.primary.path),
        desk.home.place.project().as_path()
    );
    tui.type_keys(b"2");
    tui.wait_for_text(&added.id);
    let moved = desk.home.place.0.join("moved");
    fs::rename(desk.home.place.project(), &moved).unwrap();
    tui.wait_for_text("its folder is gone");
    tui.type_keys(b"l");
    tui.wait_for_text("Its new folder there");
    // To the start of the line, and delete to its end.
    tui.type_keys(b"\x01\x0b");
    tui.type_keys(moved.to_str().unwrap().as_bytes());
    tui.type_keys(ENTER);
    desk.wait_for("the new folder", |desk| {
        (desk.projects()[0].primary.path == *moved.to_str().unwrap()).then_some(())
    });
    tui.type_keys(b"x");
    tui.wait_for_text("Every folder stays where it is, on all machines.");
    tui.type_keys(ENTER);
    desk.wait_for("the project to go", |desk| {
        desk.projects().is_empty().then_some(())
    });
    assert!(moved.join("file").exists());
    tui.type_keys(b"1");
    quit(tui);
    desk.stop();
}

const PLUGIN: &str = r##"
makima.setup({ always_yolo = true })
makima.api.register_command({
  name = "board", tui_only = true, description = "Opens a window",
  handler = function(_, ctx)
    local buf = makima.ui.buf()
    buf:line("a window of the worker")
    local win = makima.ui.open_win(buf, { title = " Board ", width = 40, height = 6 })
    while true do
      local ev = win:recv()
      if not ev or ev.type == "close" then return end
      if ev.type == "key" then
        if ev.key == "q" then win:close() break end
        buf:set_lines({ "it got " .. ev.key })
      end
    end
    local picked = makima.ui.open_list_picker({ "alpha", "beta" }, { title = "Choose one" })
    makima.ui.toast({ title = "Picked", body = "number " .. picked.index, timeout_ms = 0 })
  end,
})
makima.api.register_command({
  name = "note", tui_only = true, description = "Edits a file",
  handler = function() makima.ui.open_editor(makima.uv.cwd() .. "/note.txt") end,
})
makima.api.register_command({
  name = "paint", tui_only = false, description = "Takes a colour",
  arguments = { { name = "colour", type = "enum", choices = { "crimson", "teal" } } },
  handler = function(opts) makima.notify("painted " .. opts.values.colour) end,
})
makima.ui.bar.set("mine", { bar = "bottom", side = "left", order = 1, content = "MY-BAR" })
makima.api.register_command({
  name = "menu", tui_only = true, description = "Opens a menu",
  handler = function() assert(makima.ui.action("permission_menu", { anchor = "mine" })) end,
})
makima.api.register_command({
  name = "rows", tui_only = true, description = "Says how large the terminal is",
  handler = function() makima.notify(makima.ui.terminal_size().rows .. " rows") end,
})
makima.api.register_command({
  name = "files", tui_only = true, description = "Opens the file picker",
  handler = function() assert(makima.ui.action("file_picker")) end,
})
"##;

/// Stands in for `$EDITOR`. Once there is a [`later`] it writes nothing, and says there which file it got.
fn editor(home: &Home) -> PathBuf {
    let path = home.place.0.join("editor.sh");
    let later = later(home);
    let later = later.display();
    let script = format!(
        "if [ -e {later} ]; then printf %s \"$1\" > {later}; else printf ' and after' >> \"$1\"; fi\n"
    );
    fs::write(&path, script).unwrap();
    path
}

fn later(home: &Home) -> PathBuf {
    home.place.0.join("later")
}

/// Everything that a worker draws and asks, with a model that sees pictures. `folder` is where the
/// worker is, and `provider` who it asks. `found` is drawn once `/files` has looked for "needle".
fn use_everything(tui: &mut Tui, folder: &Path, provider: &Provider, found: &str) {
    let command = |tui: &mut Tui, text: &str| {
        tui.type_keys(text.as_bytes());
        tui.type_keys(ENTER);
    };
    fs::write(folder.join("needle-in-there"), "").unwrap();
    fs::write(folder.join("note.txt"), "before").unwrap();
    tui.wait_for_text("MY-BAR");
    command(tui, "/board");
    tui.wait_for_text("a window of the worker");
    tui.type_keys(b"k");
    tui.wait_for_text("it got k");
    tui.type_keys(b"q");
    tui.wait_for_text("Choose one");
    tui.type_keys(DOWN);
    tui.type_keys(ENTER);
    tui.wait_for_text("number 2");

    command(tui, "/note");
    poll_until("the file to be written back", || {
        fs::read_to_string(folder.join("note.txt")).unwrap() == "before and after"
    });
    // The arguments of a command are completed by the worker.
    tui.type_keys(b"/paint cr");
    // What was typed of it is drawn in another style.
    tui.wait_for_text("imson");
    tui.type_keys(TAB);
    tui.type_keys(ENTER);
    tui.wait_for_text("painted crimson");
    command(tui, "/menu");
    tui.wait_for_text("YOLO");
    tui.type_keys(ESCAPE);
    // Together with the next key it would be another one.
    tui.wait_for_frame("YOLO", false);

    command(tui, "/rows");
    tui.wait_for_text("40 rows");

    command(tui, "/files");
    tui.wait_for_text("note.txt");
    tui.type_keys(b"needle");
    // Enter takes the first row, so the others have to be gone.
    tui.wait_for_frame("note.txt", false);
    tui.wait_for_text(found);
    tui.type_keys(ENTER);
    let picture = folder.join("pixel.png");
    fs::write(&picture, super::web::PICTURE).unwrap();
    tui.type_keys(format!("\x1b[200~{}\x1b[201~", picture.display()).as_bytes());
    tui.wait_for_text("1 image");
    command(tui, "look at both");
    let turn = provider.next_turn();
    assert!(turn.request.contains("needle-in-there"));
    assert!(turn.request.contains("data:image/png;base64,iVBOR"));
    turn.finish("both seen");
    tui.wait_for_text("both seen");
}

/// What the thread's worker draws and asks on the other machine works here.
#[test]
fn ui_bridge() {
    let (desk, mut laptop) = pair();
    desk.home.set_init(PLUGIN);
    desk.home.let_it_see();
    let mut new = on(&desk.node);
    new.prompt = Some(PROMPT.to_owned());
    let started = laptop.start(new).unwrap();
    let info = laptop.wait_for("the thread", |laptop| laptop.thread(&started.thread));
    let mut command = laptop.home.command();
    command.env("TERM", "xterm-256color").arg("ukai");
    command.env("EDITOR", format!("sh {}", editor(&laptop.home).display()));
    let mut tui = Tui::open(command);
    tui.wait_for_text(PROMPT);
    tui.type_keys(ENTER);
    tui.wait_for_text(BACK);
    desk.home
        .provider
        .next_turn()
        .call("bash", &json!({ "command": "echo printed there" }));
    desk.home.provider.next_turn().finish(ANSWER);
    tui.wait_for_text(ANSWER);
    tui.wait_for_text("printed there");
    use_everything(
        &mut tui,
        Path::new(&info.cwd),
        &desk.home.provider,
        "needle-in-there",
    );

    // An editor that returns at once saves later.
    const LATE: &str = "saved later";
    let later = later(&laptop.home);
    fs::write(&later, "").unwrap();
    tui.type_keys(b"/note");
    tui.type_keys(ENTER);
    poll_until("the editor to run", || {
        !fs::read_to_string(&later).unwrap().is_empty()
    });
    tui.wait_for_text("did not change so far");
    let copy = PathBuf::from(fs::read_to_string(&later).unwrap());
    fs::write(&copy, LATE).unwrap();
    tui.wait_for_text("after your editor returned");
    let note = Path::new(&info.cwd).join("note.txt");
    assert_eq!(fs::read_to_string(note).unwrap(), LATE);

    // Files are those of the other machine.
    tui.type_keys(b"@need");
    // What was typed of it is drawn in another style.
    tui.wait_for_text("le-in-there");
    tui.type_keys(LEAVE);
    quit(tui);
    assert!(!copy.exists(), "the file has all of it");
    desk.stop();
    laptop.stop();
}

/// The same in a makima without any daemon.
#[test]
fn ui_bridge_in_makima() {
    let home = Home::new();
    home.set_init(PLUGIN);
    home.let_it_see();
    let mut command = home.command();
    command.env("TERM", "xterm-256color").arg(MODEL_ARG);
    command.env("EDITOR", format!("sh {}", editor(&home).display()));
    let mut tui = Tui::open(command);
    // The picker takes no Enter before the whole word counts. Then the style changes right behind it.
    use_everything(
        &mut tui,
        &home.place.project(),
        &home.provider,
        "m-in-there",
    );
    // While the turn still ends, the key would only cancel that.
    tui.wait_until("the agent to rest", |frame| {
        let top = rows(frame).into_iter().find(|row| row.starts_with("Main"));
        top.is_some_and(|row| !row.contains(|letter| ('\u{2801}'..='\u{28ff}').contains(&letter)))
    });
    // With nothing to cancel and nothing typed, one quits. Another would reach the terminal after
    // makima gave it back, as a signal.
    tui.type_keys(INTERRUPT);
    assert!(tui.wait().success());
}

/// A thread whose folder is gone can still be read, and goes on once the folder is back.
#[test]
fn a_thread_without_its_folder_is_read_in_the_tui() {
    let mut desk = Machine::new();
    let project = desk.add_project("app");
    let id = desk
        .start(New {
            project: Some(project.id.clone()),
            prompt: Some(PROMPT.to_owned()),
            ..New::default()
        })
        .unwrap()
        .thread;
    desk.home.provider.next_turn().finish(ANSWER);
    desk.host.wait_idle(&id);
    desk.ask::<Value>(&Request::StopThread {
        machine: desk.node.clone(),
        thread: id.clone(),
    });
    let folder = desk.home.place.project();
    let moved = desk.home.place.0.join("moved");
    fs::rename(&folder, &moved).unwrap();
    // The TUI and the command need some folder to start in.
    let mut command = desk.home.command();
    command.current_dir(&desk.home.place.0);
    let shown = command.args(["ukai", "thread", "show", &id]).output();
    let shown = String::from_utf8(shown.unwrap().stdout).unwrap();
    assert!(shown.contains(PROMPT) && shown.contains(ANSWER), "{shown}");
    assert!(
        shown.contains(&format!("project relocate {}", project.id)),
        "{shown}"
    );

    let mut command = desk.home.command();
    command.current_dir(&desk.home.place.0);
    command.env("TERM", "xterm-256color").arg("ukai");
    let mut tui = Tui::open(command);
    tui.wait_for_text("folder is gone");
    tui.type_keys(ENTER);
    tui.wait_for_text("Press l to say where it is now");
    tui.wait_for_text(ANSWER);
    tui.type_keys(b"l");
    tui.wait_for_text("Its new folder there");
    tui.type_keys(b"\x01\x0b");
    tui.type_keys(moved.to_str().unwrap().as_bytes());
    tui.type_keys(ENTER);
    // It opens by itself, with a worker.
    tui.wait_for_text(BACK);
    tui.type_keys(LEAVE);
    quit(tui);
    desk.stop();
}

/// The daemon goes and comes back under the list and under a thread.
#[test]
fn a_daemon_that_is_gone_is_said_and_found_again() {
    let mut desk = Machine::new();
    let home = desk.home.place.clone();
    let new = New {
        prompt: Some(PROMPT.to_owned()),
        ..New::default()
    };
    let id = desk.start(new).unwrap().thread;
    desk.home.provider.next_turn().finish(ANSWER);
    desk.host.wait_idle(&id);
    let mut tui = open(&desk);
    tui.wait_for_text(PROMPT);
    let Machine {
        home: kept,
        host,
        cli,
        ..
    } = desk;
    drop(cli);
    host.stop();
    tui.wait_for_text("The daemon of this machine is gone");
    let host = Host::start(&home);
    tui.wait_for_text(PROMPT);
    tui.type_keys(ENTER);
    tui.wait_for_text(ANSWER);
    host.stop();
    tui.wait_for_text(NOT_CONNECTED);
    tui.wait_for_text(ANSWER);
    let host = Host::start(&home);
    tui.wait_for_text(BACK);
    // Nothing runs that this would cancel first.
    tui.type_keys(INTERRUPT);
    quit(tui);
    host.stop();
    drop(kept);
}

#[test]
fn without_a_daemon_the_tui_says_how_to_start_one() {
    let home = Home::new();
    let mut command = home.command();
    command.env("TERM", "xterm-256color").arg("ukai");
    let mut tui = Tui::open(command);
    tui.wait_for_text("No daemon to talk to");
    tui.type_keys(b"q");
    assert!(tui.wait().success());
}

const EDIT: &[u8] = b"e";
const SEARCH: &[u8] = b"\x06";
const BACKSPACE: &[u8] = b"\x7f";
const FOCUSED: &str = "e to edit";
/// What is drawn before the text of the field: the prompt, and the colors of the text.
const IN_FIELD: &str = "\u{276f} \x1b[38;5;254;48;5;233m";

/// Leaves out what sets colors and the like.
fn without_colors(frame: &str) -> String {
    let mut pieces = frame.split("\x1b[");
    let first = pieces.next().unwrap_or_default().to_owned();
    pieces.fold(first, |plain, piece| {
        let is_color = |(codes, _): &(&str, &str)| {
            let mut codes = codes.chars();
            codes.all(|code| code.is_ascii_digit() || code == ';')
        };
        match piece.split_once('m').filter(is_color) {
            Some((_, rest)) => plain + rest,
            None => plain + "\x1b[" + piece,
        }
    })
}

struct Panel {
    tui: Tui,
    waiting: Vec<String>,
    in_field: usize,
}

impl Panel {
    fn focus(&mut self, text: &str) {
        self.tui.type_keys(b"/queue");
        self.tui.type_keys(ENTER);
        self.tui.wait_for_text(FOCUSED);
        let place = self.waiting.iter().position(|waiting| waiting == text);
        let place = place.unwrap();
        for _ in 0..place {
            self.tui.type_keys(DOWN);
        }
        self.waiting.remove(place);
    }
}

impl Screen for Panel {
    fn send(&mut self, text: &str) {
        self.tui.type_keys(&BACKSPACE.repeat(self.in_field));
        self.in_field = 0;
        self.tui.type_keys(text.as_bytes());
        self.tui.type_keys(ENTER);
        self.waiting.push(text.to_owned());
    }

    fn wait_listed(&mut self, text: &str, words: &str) {
        // The text alone may still be in the field.
        let row = format!("{text} - {words}");
        let is_there =
            |frame: &[u8]| without_colors(&String::from_utf8_lossy(frame)).contains(&row);
        self.tui.wait_until(&row, is_there);
    }

    fn wait_gone(&mut self, text: &str) {
        self.waiting.retain(|waiting| waiting != text);
        for words in ["Queue", FOCUSED] {
            if self.waiting.is_empty() {
                self.tui.wait_for_frame(words, false);
            }
        }
    }

    fn delete(&mut self, text: &str) {
        self.focus(text);
        self.tui.type_keys(ENTER);
        self.tui.wait_for_frame(text, false);
        self.tui.type_keys(ESCAPE);
        self.tui.wait_for_frame(FOCUSED, false);
    }

    fn edit(&mut self, text: &str) {
        self.focus(text);
        self.tui.type_keys(EDIT);
        self.tui.wait_for_frame(FOCUSED, false);
        self.tui.wait_for_text(&format!("{IN_FIELD}{text}"));
        self.tui.type_keys(b"!");
        self.tui.wait_for_text(&format!("{text}!"));
        self.in_field = text.len() + 1;
    }
}

#[test_case(false ; "in a thread")]
#[test_case(true ; "in a tab")]
fn waiting_messages(in_a_tab: bool) {
    let (home, discovery) = waiting::home();
    waiting::scenario(Machine::with(home), &discovery, |desk, id| {
        let tui = if in_a_tab {
            open_attached(&desk.home, &["-c", id])
        } else {
            let mut tui = open(desk);
            tui.wait_for_text(PROMPT);
            tui.type_keys(ENTER);
            tui.wait_for_text(BACK);
            tui
        };
        Panel {
            tui,
            waiting: Vec::new(),
            in_field: 0,
        }
    });
}
