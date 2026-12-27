//! One session on two screens at once: a tab of makima and the thread in `makima ukai`. The same
//! worker tells both of them the same, so the user has to see the same.

use std::cell::RefCell;
use std::iter;
use std::ops::RangeInclusive;

use unicode_width::UnicodeWidthChar;

use super::super::rc::{ENTER, open_attached, until_turn};
use super::super::terminal::Tui;
use super::tui::{BACK, TOO_EARLY, open};
use super::*;

/// The screens of each step go there, to be looked at.
const DUMP_ENV: &str = "MAKIMA_TEST_SCREENS";
const ESCAPE_TWICE: &[u8] = b"\x1b[27u\x1b[27u";
const SHIFT_TAB: &[u8] = b"\x1b[Z";
const HINT: &str = " (Ctrl+B to background)";
/// What only a client that heard the turn knows, which `makima ukai` does not show.
const TOKENS: &str = "1\u{2191} 1\u{2193}";
/// Only somebody else's answer is news.
const ANSWERED: &str = "answered on tui";
const BRAILLE: RangeInclusive<char> = '\u{2801}'..='\u{28ff}';
const RULE: char = '\u{2500}';
const SCROLLBAR: char = '\u{2590}';
/// Of the row that `makima ukai` has above all of a session.
const BANNER_ROWS: usize = 1;

/// What a terminal shows after a frame that begins on an empty screen, row by row.
pub(super) fn rows(frame: &[u8]) -> Vec<String> {
    const ROWS: usize = 40;
    const WIDEST: usize = 200;
    let text = String::from_utf8_lossy(frame);
    let mut cells = vec![vec![String::from(" "); WIDEST]; ROWS];
    let (mut row, mut column) = (0, 0);
    let mut letters = text.chars().peekable();
    while let Some(letter) = letters.next() {
        if letter != '\x1b' {
            let width = letter.width().unwrap_or(0);
            if row < ROWS && column < WIDEST {
                match width {
                    0 if column > 0 => cells[row][column - 1].push(letter),
                    0 => {}
                    _ => cells[row][column] = letter.to_string(),
                }
                for beside in 1..width {
                    cells[row][column + beside].clear();
                }
            }
            column += width;
            continue;
        }
        match letters.next() {
            Some('[') => {
                let is_end = |letter: &char| ('@'..='~').contains(letter);
                let codes: String = iter::from_fn(|| letters.next_if(|it| !is_end(it))).collect();
                if letters.next() == Some('H') {
                    let mut place = codes.split(';').map(|it| it.parse().unwrap_or(1));
                    row = place.next().unwrap_or(1).max(1) - 1;
                    column = place.next().unwrap_or(1).max(1) - 1;
                }
            }
            // Titles, links and pictures.
            Some(']' | '_' | 'P') => {
                while let Some(letter) = letters.next() {
                    if letter == '\x07' {
                        break;
                    }
                    if letter == '\x1b' {
                        letters.next();
                        break;
                    }
                }
            }
            _ => {}
        }
    }
    let lines = cells.into_iter().map(|cells| cells.concat());
    lines.map(|line| line.trim_end().to_owned()).collect()
}

/// A row without what changes while nobody does anything, and without what depends on the height: a
/// spinner, a time of day, a scrollbar.
fn steady(row: &str) -> String {
    let is_moving = |letter: &char| BRAILLE.contains(letter) || *letter == SCROLLBAR;
    let row: String = row.chars().filter(|letter| !is_moving(letter)).collect();
    let row = row
        .replace(TOKENS, "")
        .replace(ANSWERED, "")
        .replace(HINT, "");
    let is_time = |word: &str| {
        word.len() == "00:00:00".len() && word.split(':').all(|part| part.parse::<u8>().is_ok())
    };
    // A line of a frame is as long as the terminal is wide, which is another width each time.
    let is_rule = |word: &str| word.chars().all(|letter| letter == RULE);
    let words = row.split_whitespace().filter(|word| !is_time(word));
    let words = words.map(|word| if is_rule(word) { "---" } else { word });
    words.collect::<Vec<_>>().join(" ")
}

/// The rows from the last one with `from` on.
fn part<'a>(rows: &'a [String], from: &str) -> Option<&'a [String]> {
    let first = rows.iter().rposition(|row| row.contains(from))?;
    Some(&rows[first..])
}

struct Both {
    desk: Machine,
    makima: Tui,
    ukai: Tui,
}

impl Both {
    /// A thread that was asked [`PROMPT`], and nobody answered yet.
    fn new(init: &str, prepare: impl FnOnce(&Home)) -> (Self, Turn) {
        let mut desk = Machine::new();
        desk.home.set_init(init);
        prepare(&desk.home);
        let new = New {
            prompt: Some(PROMPT.to_owned()),
            ..New::default()
        };
        let id = desk.start(new).unwrap().thread;
        let turn = desk.next_turn();
        let makima = open_attached(&desk.home, &["-c", &id]);
        let mut ukai = open(&desk);
        ukai.wait_for_text(PROMPT);
        ukai.type_keys(ENTER);
        ukai.wait_for_text(BACK);
        (Self { desk, makima, ukai }, turn)
    }

    fn next_turn(&self) -> Turn {
        self.desk.home.provider.next_turn()
    }

    /// Waits until both screens have the same rows from the last one with `from` on. `until` is in
    /// what they have then.
    fn same(&self, step: &str, from: &str, until: &str) {
        let last = RefCell::new([Vec::new(), Vec::new()]);
        let seen = |tui: &Tui, place: usize| {
            tui.wait_until("a frame", |frame| {
                let rows: Vec<String> = rows(frame).iter().map(|row| steady(row)).collect();
                last.borrow_mut()[place] = rows.into_iter().filter(|row| !row.is_empty()).collect();
                true
            });
        };
        let deadline = Instant::now() + HANG_GUARD;
        loop {
            seen(&self.makima, 0);
            seen(&self.ukai, 1);
            let [makima, ukai] = &*last.borrow();
            let shown = [&makima[..], &ukai[BANNER_ROWS..]].map(|rows| part(rows, from));
            let has_it = shown[0].is_some_and(|rows| rows.iter().any(|row| row.contains(until)));
            if has_it && shown[0] == shown[1] {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "{step}: the screens differ.\nmakima:\n{}\n\nmakima ukai:\n{}",
                makima.join("\n"),
                ukai.join("\n")
            );
        }
        if let Ok(folder) = env::var(DUMP_ENV) {
            let folder = Path::new(&folder);
            for (name, rows) in ["makima", "ukai"].iter().zip(&*last.borrow()) {
                fs::write(folder.join(format!("{step}.{name}")), rows.join("\n")).unwrap();
            }
        }
    }

    fn write(tui: &mut Tui, text: &str) {
        tui.type_keys(text.as_bytes());
        tui.wait_for_text(text);
        tui.type_keys(ENTER);
    }

    fn end(self) {
        let Self { desk, makima, ukai } = self;
        drop((makima, ukai));
        desk.stop();
    }
}

impl Machine {
    fn next_turn(&self) -> Turn {
        self.home.provider.next_turn()
    }
}

/// Prompts, an answer that is still written, a permission, a call, a question, and a turn that is
/// stopped with a message waiting.
#[test]
fn a_turn_looks_the_same_on_both() {
    let (mut both, turn) = Both::new("", |_| {});
    both.same("asked", PROMPT, "Queue another prompt");
    turn.say("# Title\n\nsome **bold** text\n\n- one\n- two\n");
    both.same("streams", PROMPT, "two");
    turn.call("bash", &json!({ "command": "echo hello; echo there" }));
    both.same("permission", PROMPT, "defer, keep typing");
    both.makima.type_keys(b"y");
    let turn = both.next_turn();
    both.same("call", PROMPT, "(2 lines)");

    turn.call("question", &a_question());
    both.same("question", "echo hello", "the right one");
    both.ukai.wait_for_frame(TOO_EARLY, false);
    let turn = until_turn(&both.desk.home, &mut both.makima, ENTER);
    both.same("answered", "echo hello", "left");

    Both::write(&mut both.ukai, "one that waits");
    both.same("queued", "echo hello", "one that waits - ");
    both.makima.type_keys(ESCAPE_TWICE);
    both.makima.wait_for_text("Cancelled");
    both.ukai.wait_for_frame("Goes in", false);
    drop(turn);
    // It goes back to who wrote it, and not to who stopped the turn.
    let is_there = |frame: &[u8], start: &str| {
        let mut rows = rows(frame).into_iter();
        rows.any(|row| steady(&row).starts_with(start))
    };
    both.ukai.wait_until("the message to come back", |frame| {
        is_there(frame, "\u{276f} one that waits")
    });
    for tui in [&both.makima, &both.ukai] {
        tui.wait_until("the agent to rest", |frame| {
            is_there(frame, "Main [daemon]")
        });
    }
    both.end();
}

/// The calls of a batch are rows of their own, with what each of them did.
#[test]
fn the_calls_of_a_batch_look_the_same_on_both() {
    let (both, turn) = Both::new(YOLO, |home| {
        fs::write(home.place.project().join("a.txt"), "first\nsecond\n").unwrap();
    });
    turn.call(
        "batch",
        &json!({ "tool_calls": [
            { "tool": "bash", "parameters": { "command": "echo in a batch" } },
            { "tool": "bash", "parameters": { "command": "exit 1" } },
            { "tool": "glob", "parameters": { "pattern": "*.nothing" } },
        ] }),
    );
    let turn = both.next_turn();
    both.same("batch", PROMPT, "No files found");
    turn.call_all(&[
        (
            "write",
            &json!({ "path": "b.txt", "content": "one\ntwo\n" }),
        ),
        ("bash", &json!({ "command": "exit 3" })),
    ]);
    both.next_turn().finish(ANSWER);
    both.same("calls", "b.txt", ANSWER);
    both.end();
}

/// A mode that one of them chose, a compaction, and a turn that fails.
#[test]
fn what_happens_to_the_conversation_looks_the_same_on_both() {
    let (mut both, turn) = Both::new(YOLO, |_| {});
    turn.finish(ANSWER);
    both.same("rests", PROMPT, ANSWER);
    both.makima.type_keys(SHIFT_TAB);
    both.same("plan-mode", PROMPT, "[PLAN]");
    both.ukai.type_keys(SHIFT_TAB);
    both.same("build-mode", PROMPT, "[BUILD]");
    Both::write(&mut both.makima, "/compact");
    both.next_turn().finish("the summary of it all");
    // The core shows a note in place of the call, on a phone too.
    both.makima.wait_for_text("the summary of it all");
    both.ukai
        .wait_for_text("Everything above was summarized for the model.");
    both.end();
}

/// Whoever goes back, both screens go back.
#[test]
fn going_back_looks_the_same_on_both() {
    const SECOND: &str = "something else";
    let (mut both, turn) = Both::new(YOLO, |_| {});
    turn.finish(ANSWER);
    both.same("before", PROMPT, ANSWER);
    Both::write(&mut both.makima, SECOND);
    both.next_turn().finish("another answer");
    both.same("second", PROMPT, "another answer");
    both.makima.type_keys(ESCAPE_TWICE);
    both.makima.wait_for_text("Current context");
    both.makima.type_keys(ENTER);
    both.ukai.wait_for_frame("another answer", false);
    both.makima.wait_for_frame("another answer", false);
    // Only who went back has the prompt in the field, and only makima says what is not undone.
    both.makima.wait_for_text("Rewound from turn 2");
    both.ukai.wait_for_frame(SECOND, false);
    both.ukai.wait_for_text(ANSWER);
    both.end();
}

/// The screen of another machine loses its link in the middle of a turn, and has all of it after.
#[test]
fn a_lost_link_leaves_no_trace_in_the_conversation() {
    let (mut desk, laptop) = pair();
    desk.home.set_init(YOLO);
    let new = New {
        prompt: Some(PROMPT.to_owned()),
        ..New::default()
    };
    let id = desk.start(new).unwrap().thread;
    let turn = desk.next_turn();
    let makima = open_attached(&desk.home, &["-c", &id]);
    let mut ukai = open(&laptop);
    ukai.wait_for_text(PROMPT);
    ukai.type_keys(ENTER);
    ukai.wait_for_text(BACK);
    let both = Both { desk, makima, ukai };
    turn.call(
        "batch",
        &json!({ "tool_calls": [{ "tool": "bash", "parameters": { "command": "echo before" } }] }),
    );
    let turn = both.next_turn();
    both.desk.host.daemon.set_reachable(false);
    both.ukai.wait_for_text("not connected");
    turn.call("bash", &json!({ "command": "echo meanwhile" }));
    both.next_turn().finish(ANSWER);
    both.desk.host.wait_idle(&id);
    both.desk.host.daemon.set_reachable(true);
    both.ukai.wait_for_text(BACK);
    both.same("link", PROMPT, ANSWER);
    both.end();
    laptop.stop();
}

/// The conversation of a subagent is another one on both, with the calls that it made.
#[test]
fn a_subagent_looks_the_same_on_both() {
    const AGENTS: &[u8] = b"\x18";
    const DOWN: &[u8] = b"\x1b[B";
    const TASK: &str = "look around";
    let (mut both, turn) = Both::new(YOLO, |_| {});
    turn.call(
        "task_spawn",
        &json!({ "description": "a scout", "prompt": TASK }),
    );
    let [first, second] = [(); 2].map(|()| both.next_turn());
    let (scout, main) = match first.request.contains(PROMPT) {
        true => (second, first),
        false => (first, second),
    };
    scout.call("bash", &json!({ "command": "echo from the scout" }));
    let scout = both.next_turn();
    for tui in [&mut both.makima, &mut both.ukai] {
        tui.type_keys(AGENTS);
        tui.wait_for_text("a scout");
        tui.type_keys(DOWN);
        tui.type_keys(ENTER);
    }
    both.same("scout", TASK, "from the scout");
    drop((scout, main));
    both.end();
}

/// A picture that the user sent. What a terminal without graphics shows of it is text.
#[test]
fn a_picture_looks_the_same_on_both() {
    const TEXT: &str = "look at it";
    let (mut both, turn) = Both::new(YOLO, Home::let_it_see);
    turn.finish(ANSWER);
    both.same("before-picture", PROMPT, ANSWER);
    let picture = both.desk.home.place.project().join("pixel.png");
    fs::write(&picture, super::web::PICTURE).unwrap();
    let pasted = format!("\x1b[200~{}\x1b[201~", picture.display());
    both.ukai.type_keys(pasted.as_bytes());
    both.ukai.wait_for_text("1 image");
    Both::write(&mut both.ukai, TEXT);
    let turn = both.next_turn();
    assert!(turn.request.contains("data:image/png;base64,iVBOR"));
    turn.finish("a pixel");
    both.same("picture", ANSWER, "a pixel");
    both.end();
}

/// Each asks in its own form what to do with a plan. The conversation behind it is the same, and
/// so is what happens when one of them implements it.
#[test]
fn a_plan_leads_to_the_same_on_both() {
    const OF_MAKIMA: &str = "Plan complete";
    const OF_UKAI: &str = "The plan is complete";
    const DOWN: &[u8] = b"\x1b[B";
    let (mut both, turn) = Both::new(YOLO, |_| {});
    turn.finish(ANSWER);
    both.same("before-plan", PROMPT, ANSWER);
    both.ukai.type_keys(SHIFT_TAB);
    both.same("plans", PROMPT, "[PLAN]");
    Both::write(&mut both.ukai, "think first");
    let turn = both.next_turn();
    let plan = json!({ "path": plan_path(&turn.request), "content": "# First the tests" });
    turn.call("write", &plan);
    both.next_turn().finish("it is written");
    both.makima.wait_for_text(OF_MAKIMA);
    both.ukai.wait_for_text(OF_UKAI);
    both.ukai.wait_for_frame(TOO_EARLY, false);
    both.ukai.type_keys(DOWN);
    let turn = until_turn(&both.desk.home, &mut both.ukai, ENTER);
    assert!(turn.request.contains("First the tests"));
    turn.finish("it is implemented");
    // `makima ukai` also shows the prompt that has the plan in it, and a tab of makima does not.
    both.same("implemented", "it is implemented", "it is implemented");
    both.end();
}
