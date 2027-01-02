//! What the screens show and what their keys do, without a daemon.

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};
use std::{fs, thread};

use crossterm::event::{
    Event, KeyCode, KeyEvent, KeyModifiers, MouseButton, MouseEvent, MouseEventKind,
};
use makima_storage::now_millis;
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use serde_json::{Value, json};
use tempfile::NamedTempFile;
use test_case::test_case;
use ukai_client::work_not_known;
use ukai_core_host::view::{
    self, Answers, Ask, Contact, Copying, Dialog, DialogField, DialogKind, DialogOption, Draft,
    Fate, Item, Machine, MachineChoice, Model, NewThread, Notice, Place, Placement, PlanChoice,
    PlanOffer, Project, ProjectCopy, Queued, Revocation, SessionLink, SessionPart, Setup,
    StartQuestion, Status, ThinkingChoice, Thread, ThreadState, Waiting,
};
use ukai_core_host::{
    Action, ComposeAction, DialogAction, Failed, NewThreadAction, PermissionChoice, QuestionId,
    RevokeAction, SessionAction, SourceAnswer, Time, View, Written,
};
use ukai_protocol::{
    CopyPlan, EntryInfo, EntryState, Invitation, KEPT_ENROLL_AGAIN, PluginsInfo,
    REVOKED_THREADS_GO_ON,
};

use makima_ui::app::REWIND_WARNING;
use makima_ui::components::keybindings::key;
use makima_ui::theme::InMemoryThemesProvider;

use super::compose::NO_PROJECT;
use super::home::{
    ALSO_IN, ASKING_MODELS, Answer, DAEMON_LOST, Go, Home, LOADED_AGAIN, LOOKING, NO_DAEMON,
};
use super::late::{MOST, NOT_WATCHED, ReturnedCopy};
use super::parts::percent;
use super::qr::qr_lines;
use super::shell::Shell;
use super::surfaces::{EDITOR, PICKER, touch};
use super::world::World;

const PATIENCE: Duration = Duration::from_secs(20);
const DESK: &str = "desk-id";
const LAPTOP: &str = "laptop-id";
const SHOP: &str = "prj_shop";
const FOLDER: &str = "/work/shop";
const WARNING: &str = "git is missing there";
const QUESTION: &str = "more than 1 GiB";
const OPENS: &str = "Starting the thread";
const REASON: &str = "the disk is full";
const MESSAGE: &str = "hello there";
/// Into a file, in `$EDITOR`.
const WRITTEN: &str = "after";
const PROMPT_THREAD: &str = "_ukai/threads/prompt";
const PLAN_COPY: &str = "_ukai/transfer/plan";
const LOOK_AT_COPY: &str = "_ukai/projects/look_at_copy";
const REMOVE_COPY: &str = "_ukai/projects/remove_copy";
const ONLY_THERE: &str = "It has 1 file with uncommitted changes, and 1 commit on no remote.";
const NO_SUCH_METHOD: &str = "unknown method _ukai/projects/look_at_copy";
const DIALOG: u32 = 4;
const SMALL: (u16, u16) = (80, 24);
const BIG: (u16, u16) = (200, 60);

fn machine(id: &str, name: &str, answers: bool) -> Machine {
    Machine {
        id: id.to_owned(),
        name: name.to_owned(),
        is_online: true,
        is_client: false,
        answers,
        is_this_device: false,
        problem: None,
    }
}

fn thread(id: &str, title: &str, machine: &str, state: ThreadState) -> Thread {
    Thread {
        id: id.to_owned(),
        machine: machine.to_owned(),
        project: Some(SHOP.to_owned()),
        title: title.to_owned(),
        cwd: FOLDER.to_owned(),
        updated_at: Time(0),
        state,
        is_online: true,
        is_read_only: false,
        jobs: 0,
    }
}

fn copy(machine: &str, path: &str) -> ProjectCopy {
    ProjectCopy {
        machine: machine.to_owned(),
        path: path.to_owned(),
        from: DESK.to_owned(),
        copied_at: Time(0),
        is_made_by_ukai: true,
    }
}

fn world() -> World {
    World {
        contact: Contact::Connected {
            machine: LAPTOP.to_owned(),
            is_direct: true,
        },
        was_connected: true,
        machines: vec![
            machine(LAPTOP, "laptop", true),
            machine(DESK, "desk", false),
        ],
        projects: vec![Project {
            id: SHOP.to_owned(),
            name: "shop".to_owned(),
            machine: DESK.to_owned(),
            path: FOLDER.to_owned(),
            copies: vec![copy(LAPTOP, "/copies/shop")],
            copying: Vec::new(),
            missing: Vec::new(),
        }],
        threads: vec![
            thread("one", "fix the tests", DESK, ThreadState::Working),
            thread(
                "two",
                "rename things",
                LAPTOP,
                ThreadState::WaitsForPermission,
            ),
        ],
        ..World::default()
    }
}

struct Screen {
    home: Home,
}

impl Screen {
    fn of(world: World) -> Self {
        Self::at(FOLDER, world)
    }

    fn at(cwd: &str, world: World) -> Self {
        let themes = Arc::new(InMemoryThemesProvider::bundled());
        Self {
            home: Home::new(Shell::played(world), themes, cwd.into()),
        }
    }

    /// The core shows something.
    fn show(&mut self, view: View) {
        self.home.shell().show(view);
        self.home.catch_up();
    }

    fn form(&mut self, form: &NewThread) {
        self.show(View::NewThread(Some(form.clone())));
    }

    /// What the core was told since the last look.
    fn acted(&mut self) -> Vec<Action> {
        self.home.shell().take_acted()
    }

    /// What the form was told since the last look.
    fn chosen(&mut self) -> Vec<NewThreadAction> {
        let acted = self.acted().into_iter();
        let acts = acted.filter_map(|action| match action {
            Action::NewThread(act) => Some(act),
            _ => None,
        });
        acts.collect()
    }

    /// The one question with this method that the daemon was asked, and its parameters.
    fn asked(&mut self, method: &str) -> (QuestionId, Value) {
        let mut acted = self.acted().into_iter();
        let asked = acted.find_map(|action| match action {
            Action::Ask {
                question: Some(question),
                method: asked,
                params,
            } if asked == method => Some((question, serde_json::from_str(params.text()).unwrap())),
            _ => None,
        });
        asked.unwrap_or_else(|| panic!("{method} was not asked"))
    }

    /// The user takes note of what comes of it.
    fn answer(&mut self, question: QuestionId, answer: Result<Value, &str>) {
        self.answer_at_once(question, answer);
        self.home.pass_a_moment();
    }

    fn answer_at_once(&mut self, question: QuestionId, answer: Result<Value, &str>) {
        self.reply(question, answer.map_err(Failed::undone));
    }

    fn reply(&mut self, question: QuestionId, answer: Result<Value, Failed>) {
        let answer = answer.map(|answer| serde_json::from_str(&answer.to_string()).unwrap());
        self.home.shell().answer(question, answer);
        self.home.catch_up();
    }

    fn key(&mut self, code: KeyCode) -> Option<Go> {
        let key = KeyEvent::new(code, KeyModifiers::NONE);
        self.home.handle(Event::Key(key))
    }

    fn keys(&mut self, keys: &str) {
        for key in keys.chars() {
            assert!(self.key(KeyCode::Char(key)).is_none());
        }
    }

    fn draw(&mut self, (width, height): (u16, u16)) -> Vec<String> {
        let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
        terminal.draw(|frame| self.home.draw(frame)).unwrap();
        let buffer = terminal.backend().buffer();
        let rows = buffer.content().chunks(usize::from(width));
        rows.map(|row| row.iter().map(|cell| cell.symbol()).collect())
            .collect()
    }

    fn text(&mut self) -> String {
        self.draw(SMALL).join("\n")
    }

    /// The row with {text}.
    fn row(&mut self, text: &str) -> String {
        let rows = self.draw(SMALL);
        let row = rows.iter().find(|row| row.contains(text));
        row.unwrap_or_else(|| panic!("no '{text}' in\n{}", rows.join("\n")))
            .clone()
    }
}

#[test_case(SMALL ; "small")]
#[test_case(BIG ; "big")]
fn a_thread_shows_its_state_project_and_machine(size: (u16, u16)) {
    let rows = Screen::of(world()).draw(size);
    let row = |title: &str| rows.iter().find(|row| row.contains(title)).unwrap();
    for part in ["shop", "desk", "working"] {
        assert!(row("fix the tests").contains(part), "{part}: {rows:#?}");
    }
    for part in ["!", "laptop", "asks permission"] {
        assert!(row("rename things").contains(part), "{part}: {rows:#?}");
    }
    let column = |title: &str| {
        row(title)
            .find("shop")
            .map(|at| row(title)[..at].chars().count())
    };
    assert_eq!(column("fix the tests"), column("rename things"));
}

#[test_case(ThreadState::Idle, 1 => "1 job running")]
#[test_case(ThreadState::Idle, 2 => "2 jobs running")]
#[test_case(ThreadState::Working, 1 => "working")]
fn a_thread_says_what_runs_in_the_background(state: ThreadState, jobs: u64) -> String {
    let thread = Thread {
        jobs,
        ..thread("one", "x", DESK, state)
    };
    super::views::state_of(&thread).1
}

#[test_case(ThreadState::Copying { bytes: 1, total: 4 } => "copying 25%")]
#[test_case(ThreadState::WaitsForAnswer => "asks a question")]
#[test_case(ThreadState::Resting => "resting")]
#[test_case(ThreadState::Failed { reason: "disk".to_owned() } => "failed: disk")]
fn a_thread_says_how_it_is(state: ThreadState) -> String {
    let mut one = thread("one", "", DESK, state);
    let text = super::views::state_of(&one).1;
    one.is_online = false;
    assert_eq!(super::views::state_of(&one).1, "offline");
    text
}

/// The list is sorted anew all the time, and a key acts on what was selected.
#[test]
fn the_selection_stays_on_its_thread() {
    let mut screen = Screen::of(world());
    screen.key(KeyCode::Down);
    let mut news = world();
    news.threads.reverse();
    let selected = |home: &Home| home.selected_thread().unwrap().id.clone();
    assert_eq!(selected(&screen.home), "two");
    screen.home.follow(news.into());
    assert_eq!(selected(&screen.home), "two");
}

#[test]
fn a_thread_goes_only_after_a_yes() {
    let mut screen = Screen::of(world());
    screen.keys("d");
    let asked = screen.text();
    assert!(asked.contains("Delete the thread?") && asked.contains("gone for good"));
    screen.key(KeyCode::Esc);
    assert!(!screen.text().contains("Delete the thread?"));
}

/// The thread at the top of the list, on screen and ready.
fn opened() -> Screen {
    let mut screen = Screen::of(world());
    screen.key(KeyCode::Enter);
    let thread = "one".to_owned();
    assert_eq!(screen.acted(), [Action::Open { thread }]);
    screen.part(SessionPart::Link(SessionLink::Ready));
    screen
}

impl Screen {
    fn part(&mut self, part: SessionPart) {
        let thread = "one".to_owned();
        self.show(View::Thread { thread, part });
    }

    /// What the thread was told since the last look.
    fn told(&mut self) -> Vec<SessionAction> {
        let acted = self.acted().into_iter();
        let acts = acted.filter_map(|action| match action {
            Action::Thread { thread, act } if thread == "one" => Some(act),
            _ => None,
        });
        acts.collect()
    }
}

#[test]
fn a_thread_shows_what_was_said_and_where_it_is() {
    let mut screen = opened();
    let items = vec![
        Item::User {
            text: "a question".to_owned(),
            pictures: 0,
        },
        Item::Agent {
            text: "an answer".to_owned(),
            writer: None,
            pictures: 0,
        },
    ];
    let (total, at) = (2, 0);
    screen.part(SessionPart::Items { total, at, items });
    let shown = screen.text();
    for text in ["shop on desk", "Alt+Q", "a question", "an answer"] {
        assert!(shown.contains(text), "{text}: {shown}");
    }
    let since = Time(now_millis());
    let reason = "desk is offline".to_owned();
    screen.part(SessionPart::Link(SessionLink::Lost { since, reason }));
    let shown = screen.text();
    assert!(shown.contains("not connected") && shown.contains("desk is offline"));
    assert!(shown.contains("an answer"), "{shown}");
}

#[test]
fn a_message_is_written_and_sent() {
    let mut screen = opened();
    screen.part(field(1, ""));
    screen.keys("hi");
    let written = |text: &str| {
        SessionAction::Compose(ComposeAction::Write(Written {
            revision: 1,
            text: text.to_owned(),
            caret: text.len() as u32,
        }))
    };
    assert_eq!(screen.told(), [written("h"), written("hi")]);
    screen.key(KeyCode::Enter);
    assert_eq!(screen.told(), [SessionAction::Compose(ComposeAction::Send)]);
    screen.part(field(2, ""));
    screen.key(KeyCode::Up);
    let recall = ComposeAction::Recall { is_older: true };
    assert_eq!(screen.told(), [SessionAction::Compose(recall)]);
}

fn field(revision: u32, text: &str) -> SessionPart {
    SessionPart::Draft(Draft {
        field: view::Field {
            revision,
            text: text.to_owned(),
            caret: text.len() as u32,
        },
        ..Draft::default()
    })
}

#[test]
fn the_arrows_go_through_the_rows_of_a_long_message_first() {
    let mut screen = opened();
    let text = "word ".repeat(30);
    screen.part(field(1, &text));
    screen.text();
    let recall = |is_older| SessionAction::Compose(ComposeAction::Recall { is_older });
    for (key, is_older) in [(KeyCode::Up, true), (KeyCode::Down, false)] {
        screen.key(key);
        let told = screen.told();
        let [SessionAction::Compose(ComposeAction::Write(written))] = told.as_slice() else {
            panic!("the caret did not move: {told:?}");
        };
        assert_eq!(written.text, text);
        screen.key(key);
        assert_eq!(screen.told(), [recall(is_older)]);
    }
}

fn file(is_refused: bool, text: &str, problem: Option<&str>) -> SessionPart {
    editor(Some(json!({ "path": "/note.txt", "file_name": "note.txt",
        "field": { "revision": 1, "text": text, "caret": 0 }, "is_saving": false,
        "is_unsaved": is_refused, "is_refused": is_refused, "problem": problem, "earlier": [] })))
}

fn file_on_its_way() -> SessionPart {
    editor(Some(json!({ "path": "/note.txt", "file_name": "note.txt",
        "field": { "revision": 1, "text": WRITTEN, "caret": 0 }, "is_saving": true,
        "is_unsaved": true, "is_refused": false, "problem": null, "earlier": [] })))
}

fn editor(state: Option<Value>) -> SessionPart {
    SessionPart::Surface(view::Surface {
        name: EDITOR.to_owned(),
        id: 1,
        state: state.map(|state| serde_json::from_str(&state.to_string()).unwrap()),
    })
}

impl Screen {
    /// The user makes `text` of what is in `$EDITOR`, while the core shows `meanwhile`.
    fn edit(&mut self, go: Option<Go>, meanwhile: SessionPart, text: &str) {
        let Some(Go::Edit { what, .. }) = go else {
            panic!("nothing is edited");
        };
        let thread = "one".to_owned();
        let part = meanwhile;
        self.home.shell().show(View::Thread { thread, part });
        self.home.go_away();
        self.home.come_back(what, Ok(text.to_owned()));
    }

    /// The editor returned at once, and the user saves something in it now. Gives the copy, and the save that
    /// the core was asked for.
    fn write_late(&mut self) -> (PathBuf, QuestionId) {
        let place = self.edit_file("before", true);
        let shown = self.text();
        assert!(shown.contains("did not change so far"), "{shown}");
        fs::write(&place, WRITTEN).unwrap();
        let settled = SystemTime::now() - Duration::from_secs(1);
        let copy = File::options().write(true).open(&place).unwrap();
        copy.set_modified(settled).unwrap();
        self.acted();
        self.home.catch_up();
        let told = self.told();
        let [
            SessionAction::SaveLate {
                question,
                editor: 1,
                text,
            },
        ] = &told[..]
        else {
            panic!("{told:?}");
        };
        assert_eq!(text, WRITTEN);
        (place, *question)
    }

    /// The user writes into a file in `$EDITOR`. Gives the copy that they have there.
    fn write_file(&mut self) -> PathBuf {
        self.edit_file(WRITTEN, false)
    }

    fn edit_file(&mut self, written: &str, at_once: bool) -> PathBuf {
        let thread = "one".to_owned();
        let part = file(false, "before", None);
        self.home.shell().show(View::Thread { thread, part });
        let Some(Go::Edit { what, name, .. }) = self.home.catch_up() else {
            panic!("nothing is edited");
        };
        let path = NamedTempFile::new().unwrap().into_temp_path();
        fs::write(&path, written).unwrap();
        let place = path.to_path_buf();
        self.home.go_away();
        let copy = ReturnedCopy {
            name,
            path,
            known: written.to_owned(),
            is_changed: !at_once,
            at_once,
        };
        self.home.watch_copy(&what, copy);
        self.home.come_back(what, Ok(written.to_owned()));
        place
    }
}

/// {notices} are what is told at the end.
fn assert_kept(notices: &[String], place: &Path) {
    let [notice] = notices else {
        panic!("{notices:?}");
    };
    assert!(notice.contains(place.to_str().unwrap()), "{notice}");
    assert_eq!(fs::read_to_string(place).unwrap(), WRITTEN);
    fs::remove_file(place).unwrap();
}

/// The oldest copy without changes goes, and its editor may still be open.
#[test]
fn a_copy_that_is_not_watched_any_more_is_named() {
    let mut screen = opened();
    let thread = "one".to_owned();
    let part = file(false, "before", None);
    screen.home.shell().show(View::Thread { thread, part });
    let Some(Go::Edit { what, name, .. }) = screen.home.catch_up() else {
        panic!("nothing is edited");
    };
    for _ in 0..=MOST {
        let copy = ReturnedCopy {
            name: name.clone(),
            path: NamedTempFile::new().unwrap().into_temp_path(),
            known: "before".to_owned(),
            is_changed: false,
            at_once: false,
        };
        screen.home.watch_copy(&what, copy);
    }
    let shown = screen.draw(BIG).join("\n");
    assert!(
        shown.contains(NOT_WATCHED.trim_start_matches(':').trim()),
        "{shown}"
    );
}

#[test]
fn a_file_that_was_refused_stays_where_the_box_says() {
    let mut screen = opened();
    let place = screen.write_file();
    screen.part(file_on_its_way());
    screen.part(file(true, WRITTEN, Some(REASON)));
    screen.part(editor(None));
    let shown = screen.draw(BIG).join("\n");
    let name = place.file_name().unwrap().to_str().unwrap();
    assert!(shown.contains(ALSO_IN) && shown.contains(name), "{shown}");
    screen.home.pass_a_moment();
    screen.key(KeyCode::Enter);
    assert!(!screen.draw(BIG).join("\n").contains(ALSO_IN));
    assert_kept(&screen.home.close(), &place);
}

#[test_case(false ; "before_the_core_began_to_save_it")]
#[test_case(true ; "while_it_was_saved")]
fn a_file_that_nobody_confirmed_is_named_at_the_end(is_saving: bool) {
    let mut screen = opened();
    let place = screen.write_file();
    if is_saving {
        screen.part(file_on_its_way());
    }
    assert_kept(&screen.home.close(), &place);
}

#[test]
fn a_file_that_was_saved_leaves_no_copy() {
    let mut screen = opened();
    let place = screen.write_file();
    screen.part(file_on_its_way());
    screen.part(editor(None));
    assert!(!place.exists());
    assert!(screen.home.close().is_empty());
}

#[test]
fn what_an_editor_saves_late_leaves_no_copy_once_it_is_saved() {
    let mut screen = opened();
    let (place, question) = screen.write_late();
    screen.answer(question, Ok(Value::Null));
    assert!(place.exists(), "the user may go on in it");
    assert!(screen.home.close().is_empty() && !place.exists());
}

#[test]
fn what_an_editor_saves_late_stays_where_the_box_says_if_it_is_refused() {
    let mut screen = opened();
    let (place, question) = screen.write_late();
    screen.answer(question, Err(REASON));
    let shown = screen.draw(BIG).join("\n");
    let name = place.file_name().unwrap().to_str().unwrap();
    for told in [ALSO_IN, name, REASON, WRITTEN] {
        assert!(shown.contains(told), "{told} is missing in {shown}");
    }
    assert_kept(&screen.home.close(), &place);
}

/// As after a lost link.
#[test_case(false ; "while_the_thread_is_open")]
#[test_case(true ; "after_the_thread_was_left")]
fn what_an_editor_saves_late_is_named_at_the_end_if_nobody_confirmed_it(is_left: bool) {
    let mut screen = opened();
    let (place, _) = screen.write_late();
    if is_left {
        screen.home.handle(Event::Key(key::QUIT.to_key_event()));
        let is_left = |act: &Action| matches!(act, Action::Leave { .. });
        assert!(screen.acted().iter().any(is_left));
    }
    assert_kept(&screen.home.close(), &place);
}

#[test]
fn a_file_is_saved_also_if_the_link_broke_while_it_was_edited() {
    let mut screen = opened();
    let thread = "one".to_owned();
    let part = file(false, "before", None);
    screen.home.shell().show(View::Thread { thread, part });
    let go = screen.home.catch_up();
    screen.edit(go, file(false, "before", Some(REASON)), "after");
    let event = |event: Value| touch(EDITOR, 1, &event);
    let written = json!({ "type": "write", "revision": 1, "text": "after", "caret": 0 });
    let save = json!({ "type": "save" });
    assert_eq!(screen.told(), [event(written), event(save)]);
    assert!(!screen.text().contains("before"));

    screen.part(file(true, "after", Some(REASON)));
    assert_eq!(screen.told(), [event(json!({ "type": "discard" }))]);
    let shown = screen.text();
    assert!(shown.contains(REASON) && shown.contains("after"), "{shown}");
}

#[test_case("old", "back\n\nold", "back\n\nnew" ; "a message came back")]
#[test_case("", "back", "back\n\nnew" ; "a message came back to an empty field")]
#[test_case("old", "old", "new" ; "nothing came")]
fn a_message_from_an_editor_stays_beside_what_came_meanwhile(
    before: &str,
    now: &str,
    expected: &str,
) {
    let mut screen = opened();
    screen.part(field(1, before));
    let key = key::EDIT_INPUT.to_key_event();
    let go = screen.home.handle(Event::Key(key));
    let go = go.or_else(|| screen.home.catch_up());
    screen.edit(go, field(2, now), "new\n");
    let told = screen.told();
    let Some(SessionAction::Compose(ComposeAction::Write(written))) = told.last() else {
        panic!("nothing was written: {told:?}");
    };
    assert_eq!((written.revision, written.text.as_str()), (2, expected));
}

#[test]
fn an_ask_of_another_agent_stops_that_one() {
    let mut screen = opened();
    let id = "child a".to_owned();
    screen.part(SessionPart::Asks(vec![Ask::Other {
        id: id.clone(),
        from: Some("a look".to_owned()),
        text: REASON.to_owned(),
    }]));
    screen.key(KeyCode::Esc);
    assert_eq!(screen.told(), [SessionAction::StopAsker { ask: id }]);
}

/// Nothing can be stopped there, and the key would do nothing.
#[test_case(SessionLink::Ready, false)]
#[test_case(SessionLink::Opening, true)]
fn ctrl_c_leaves_a_thread_that_cannot_be_stopped(link: SessionLink, leaves: bool) {
    let mut screen = opened();
    let is_working = true;
    screen.part(SessionPart::Status(Status {
        is_working,
        failure: None,
        has_plan: false,
    }));
    screen.part(SessionPart::Link(link));
    screen.told();
    screen.home.handle(Event::Key(key::QUIT.to_key_event()));
    let left = screen.acted().contains(&Action::Leave {
        thread: "one".to_owned(),
    });
    assert_eq!(left, leaves);
}

#[test]
fn ctrl_c_clears_the_message_then_stops_the_turn_and_then_leaves() {
    let mut screen = opened();
    let quit = |screen: &mut Screen| {
        screen.home.handle(Event::Key(key::QUIT.to_key_event()));
    };
    let working = |is_working| {
        SessionPart::Status(Status {
            is_working,
            failure: None,
            has_plan: false,
        })
    };
    screen.part(working(true));
    let picture = view::Attached {
        id: 7,
        name: "one.png".to_owned(),
        is_read: true,
    };
    let typed = view::Field {
        revision: 1,
        text: MESSAGE.to_owned(),
        caret: 0,
    };
    screen.part(SessionPart::Draft(Draft {
        field: typed,
        pictures: vec![picture],
        ..Draft::default()
    }));
    screen.told();
    quit(&mut screen);
    let cleared = ComposeAction::Write(Written {
        revision: 1,
        text: String::new(),
        caret: 0,
    });
    let gone = ComposeAction::Detach { id: 7 };
    assert_eq!(screen.told(), [cleared, gone].map(SessionAction::Compose));
    screen.part(field(1, ""));
    quit(&mut screen);
    assert_eq!(screen.told(), [SessionAction::Stop]);
    screen.part(working(false));
    quit(&mut screen);
    let thread = "one".to_owned();
    assert!(screen.acted().contains(&Action::Leave { thread }));
}

#[test_case(KeyCode::Tab, "", None ; "a_plain_tab")]
#[test_case(KeyCode::BackTab, "", Some("plan") ; "shift_tab")]
#[test_case(KeyCode::BackTab, "!ls", None ; "shift_tab_in_a_shell_command")]
fn shift_tab_switches_the_mode(code: KeyCode, text: &str, expected: Option<&str>) {
    let mut screen = opened();
    let raw = |value: Value| serde_json::from_value(value).unwrap();
    screen.part(SessionPart::Setup(Setup {
        modes: raw(json!([{ "id": "build", "label": "" }, { "id": "plan", "label": "" }])),
        config: Some(raw(json!({ "mode": { "id": "build" } }))),
        ..Setup::default()
    }));
    screen.part(field(1, text));
    screen.told();
    screen.key(code);
    let expected = expected.map(|id| json!({ "type": "mode", "id": id }));
    let told = screen.told().into_iter().map(|act| match act {
        SessionAction::Configure(change) => serde_json::to_value(change).unwrap(),
        act => panic!("{act:?}"),
    });
    assert_eq!(told.collect::<Vec<_>>(), Vec::from_iter(expected));
}

#[test]
fn a_picker_of_a_plugin_asks_before_it_deletes() {
    const AGAIN: &str = "Press Ctrl+D again to delete";
    let mut screen = opened();
    let state = json!({ "picker": 1, "items": [{ "label": "a memory" }] });
    screen.part(SessionPart::Surface(view::Surface {
        name: PICKER.to_owned(),
        id: 1,
        state: Some(serde_json::from_value(state).unwrap()),
    }));
    screen.told();
    let delete = KeyEvent::new(KeyCode::Char('d'), KeyModifiers::CONTROL);
    screen.home.handle(Event::Key(delete));
    assert_eq!(screen.told(), []);
    assert!(screen.text().contains(AGAIN));
    screen.key(KeyCode::Down);
    assert!(!screen.text().contains(AGAIN));
    screen.told();
    for _ in 0..2 {
        screen.home.handle(Event::Key(delete));
    }
    let deleted = touch(PICKER, 1, &json!({ "type": "delete", "index": 0 }));
    assert_eq!(screen.told(), [deleted]);
}

/// The next core is a real one, and shows the thread from the beginning.
#[test]
fn nothing_stays_on_screen_of_a_core_that_ended() {
    const LIVE: &str = "half an answer";
    const SCOPE: &str = "rm -r *";
    let mut screen = opened();
    screen.part(SessionPart::Live(view::Live {
        text: LIVE.to_owned(),
        ..view::Live::default()
    }));
    // It comes letter by letter.
    let begun = Instant::now();
    while !screen.text().contains(LIVE) {
        assert!(begun.elapsed() < PATIENCE, "the answer never came");
        thread::yield_now();
    }
    screen.part(SessionPart::Asks(vec![Ask::Permission {
        id: "ask".to_owned(),
        from: None,
        tool: "bash".to_owned(),
        scopes: vec![SCOPE.to_owned()],
        choices: Vec::new(),
    }]));
    assert!(screen.text().contains(SCOPE));
    screen.home.shell().break_core();
    screen.home.catch_up();
    let shown = screen.text();
    assert!(
        !shown.contains(LIVE) && !shown.contains(SCOPE) && shown.contains("opening"),
        "{shown}"
    );
    assert!(shown.contains(LOADED_AGAIN), "{shown}");
}

fn permission() -> Ask {
    permission_for(&["rm -r *"])
}

fn permission_for(scopes: &[&str]) -> Ask {
    Ask::Permission {
        id: "ask".to_owned(),
        from: None,
        tool: "bash".to_owned(),
        scopes: scopes.iter().map(|scope| (*scope).to_owned()).collect(),
        choices: Vec::new(),
    }
}

#[test_case("y", PermissionChoice::AllowOnce)]
#[test_case("sy", PermissionChoice::AllowSession)]
#[test_case("ay", PermissionChoice::AllowProject)]
#[test_case("Ay", PermissionChoice::AllowAlways)]
#[test_case("dy", PermissionChoice::DenyProject)]
#[test_case("Dy", PermissionChoice::DenyAlways)]
fn a_permission_is_given(keys: &str, choice: PermissionChoice) {
    let mut screen = opened();
    screen.part(SessionPart::Asks(vec![permission()]));
    let shown = screen.text();
    assert!(shown.contains("Permission Required") && shown.contains("rm -r *"));
    screen.keys(keys);
    let ask = "ask".to_owned();
    assert_eq!(screen.told(), [SessionAction::Permit { ask, choice }]);
}

/// A command that could pass for two would be allowed for the first alone.
#[test]
fn a_command_of_several_lines_is_one_command() {
    let mut screen = opened();
    let asked = permission_for(&["if true\nrm -r build\nfi", "ls"]);
    screen.part(SessionPart::Asks(vec![asked]));
    let shown = screen.text();
    assert!(shown.contains("rm -r build"), "{shown}");
    assert!(
        !shown.contains("+ rm") && !shown.contains("+ fi"),
        "{shown}"
    );
    assert!(shown.contains("+ ls"), "{shown}");
}

/// The letter was meant for the word.
#[test_case(Answers::Writing, false ; "in_the_middle_of_it")]
#[test_case(Answers::Early, true ; "at_its_beginning")]
fn an_ask_that_comes_up_takes_no_letter(answers: Answers, is_on_screen: bool) {
    const TITLE: &str = "Permission Required";
    let mut screen = opened();
    screen.keys("hell");
    screen.told();
    screen.part(SessionPart::Asks(vec![permission()]));
    screen.part(SessionPart::Answers(answers));
    let shown = screen.text();
    assert_eq!(shown.contains(TITLE), is_on_screen, "{shown}");
    assert_eq!(shown.contains("Pause, and you can answer"), !is_on_screen);
    screen.keys("y");
    let told = screen.told();
    let [SessionAction::Compose(ComposeAction::Write(written))] = told.as_slice() else {
        panic!("{told:?}");
    };
    assert_eq!(written.text, "helly");
    screen.part(SessionPart::Answers(Answers::Taken));
    screen.keys("y");
    let (ask, choice) = ("ask".to_owned(), PermissionChoice::AllowOnce);
    assert_eq!(screen.told(), [SessionAction::Permit { ask, choice }]);
}

fn dialog(kind: DialogKind, options: &[&str]) -> Dialog {
    let options = options.iter().map(|label| DialogOption {
        label: (*label).to_owned(),
        detail: None,
        section: None,
        is_on: None,
    });
    Dialog {
        id: DIALOG,
        kind,
        title: "What now?".to_owned(),
        text: "read this".to_owned(),
        url: None,
        field: None,
        options: options.collect(),
        is_waiting: false,
        plan: None,
    }
}

/// A budget in tokens has no name, and the first row would turn thinking off.
#[test]
fn enter_on_an_untouched_thinking_menu_keeps_the_setting() {
    let mut screen = opened();
    let choice = |setting: Value, label: &str, is_chosen| ThinkingChoice {
        setting: serde_json::from_value(setting).unwrap(),
        label: label.to_owned(),
        is_chosen,
    };
    screen.part(SessionPart::Setup(Setup {
        thinking: vec![
            choice(json!("off"), "off", false),
            choice(json!(8192), "8192 (sent as high)", true),
        ],
        ..Setup::default()
    }));
    let menu = json!({ "action": "thinking_menu", "anchor": null });
    screen.part(SessionPart::Surface(view::Surface {
        name: "menu".to_owned(),
        id: 0,
        state: Some(serde_json::from_value(menu).unwrap()),
    }));
    assert!(screen.text().contains("8192 (sent as high)"));
    screen.told();
    screen.key(KeyCode::Enter);
    let change = json!({ "type": "model", "selection": { "thinking": 8192 }, "save": "nothing" });
    let configured = screen.told().into_iter().find_map(|act| match act {
        SessionAction::Configure(change) => Some(serde_json::to_value(change).unwrap()),
        _ => None,
    });
    assert_eq!(configured, Some(change));
}

fn in_dialog(act: DialogAction) -> SessionAction {
    SessionAction::Dialog { id: DIALOG, act }
}

#[test_case(DialogKind::Login, "What now?", true ; "a_login")]
#[test_case(DialogKind::Rewind, REWIND_WARNING, false ; "going_back_asks_as_makima_does")]
fn a_dialog_is_read_and_chosen_from(kind: DialogKind, title: &str, has_text: bool) {
    let mut screen = opened();
    screen.part(SessionPart::Dialog(Some(dialog(kind, &["one", "other"]))));
    let shown = screen.draw(BIG).join("\n");
    for text in [title, "one", "other"] {
        assert!(shown.contains(text), "{text}: {shown}");
    }
    assert_eq!(shown.contains("read this"), has_text, "{shown}");
    screen.told();
    screen.key(KeyCode::Down);
    screen.key(KeyCode::Enter);
    let choose = in_dialog(DialogAction::Choose { option: 1 });
    assert_eq!(screen.told(), [choose]);
    screen.key(KeyCode::Esc);
    assert_eq!(screen.told(), [in_dialog(DialogAction::Close)]);
    screen.part(SessionPart::Dialog(None));
    assert!(!screen.text().contains(title));
}

fn task(agent: &str, name: &str, call: Option<&str>) -> view::Task {
    view::Task {
        agent: agent.to_owned(),
        call: call.map(str::to_owned),
        name: name.to_owned(),
        depth: u32::from(!name.is_empty()),
        is_over: (!name.is_empty()).then_some(false),
        has_failed: false,
        last: format!("{name} said"),
        context_size: 1_500,
        began: None,
    }
}

fn on_agent(agent: &str) -> SessionAction {
    let agent = Some(agent.to_owned());
    SessionAction::Agent { agent }
}

/// Each conversation is behind the list while the cursor is on it, and Esc has the first one back.
#[test]
fn a_list_of_agents_shows_what_each_of_them_said() {
    let mut screen = opened();
    screen.part(SessionPart::Agents {
        agents: Vec::new(),
        shown: Some("main".to_owned()),
    });
    let open = KeyEvent::new(KeyCode::Char('x'), KeyModifiers::CONTROL);
    let list = [true, false].map(|are_shown| SessionAction::Tasks { are_shown });
    for leaves in [KeyCode::Esc, KeyCode::Enter] {
        screen.told();
        screen.home.handle(Event::Key(open));
        assert_eq!(screen.told(), list[..1]);
        let tasks = |scout: &str| {
            let call = task("scout", "make", Some("c1"));
            SessionPart::Tasks(vec![
                task("main", "", None),
                task("scout", scout, None),
                call,
            ])
        };
        screen.part(tasks("a scout"));
        let shown = screen.draw(BIG).join("\n");
        for text in ["Tasks", "Main", "a scout", "a scout said", "1.5k", "make"] {
            assert!(shown.contains(text), "{text}: {shown}");
        }
        screen.key(KeyCode::Down);
        assert_eq!(screen.told(), [on_agent("scout")]);
        // The cursor stays, and nothing is asked again.
        screen.part(tasks("another name"));
        screen.key(leaves);
        let after = match leaves {
            KeyCode::Esc => vec![on_agent("main"), list[1].clone()],
            _ => vec![list[1].clone()],
        };
        assert_eq!(screen.told(), after);
        assert!(!screen.draw(BIG).join("\n").contains("Tasks"));
    }
}

const PLAN_CHOICES: [PlanChoice; 6] = [
    PlanChoice::Refine,
    PlanChoice::Implement,
    PlanChoice::Model,
    PlanChoice::CurrentModel,
    PlanChoice::Parallel,
    PlanChoice::Edit,
];

fn plan_dialog(is_parallel: bool) -> SessionPart {
    let staged = json!({ "provider": "mock", "id": "other" }).to_string();
    let offer = PlanOffer {
        choices: PLAN_CHOICES.to_vec(),
        model: "mock/slow".to_owned(),
        staged: serde_json::from_str(&staged).ok(),
        is_parallel,
    };
    let labels = PLAN_CHOICES.map(|_| "of the core");
    SessionPart::Dialog(Some(Dialog {
        plan: Some(offer),
        ..dialog(DialogKind::Plan, &labels)
    }))
}

fn chosen(choice: PlanChoice) -> SessionAction {
    let option = PLAN_CHOICES.iter().position(|it| *it == choice).unwrap() as u32;
    in_dialog(DialogAction::Choose { option })
}

/// What its rows do is found by what the core offers and not by their place.
#[test_case(0, KeyCode::Enter, in_dialog(DialogAction::Close) ; "refine")]
#[test_case(1, KeyCode::Enter, chosen(PlanChoice::Implement) ; "implement")]
#[test_case(2, KeyCode::Enter, chosen(PlanChoice::Model) ; "another_model")]
#[test_case(3, KeyCode::Enter, chosen(PlanChoice::CurrentModel) ; "the_model_of_the_agent")]
#[test_case(1, KeyCode::Char(' '), chosen(PlanChoice::Parallel) ; "in_parallel")]
#[test_case(1, KeyCode::Esc, in_dialog(DialogAction::Close) ; "put_away")]
fn a_plan_has_the_form_of_makima(downs: usize, pressed: KeyCode, expected: SessionAction) {
    let mut screen = opened();
    screen.part(plan_dialog(false));
    let shown = screen.draw(BIG).join("\n");
    for text in ["Plan complete", "Refine plan", "mock/other", "selected"] {
        assert!(shown.contains(text), "{text}: {shown}");
    }
    for text in ["Clear context", "of the core", "(parallel)"] {
        assert!(!shown.contains(text), "{text}: {shown}");
    }
    screen.told();
    for _ in 0..downs {
        screen.key(KeyCode::Down);
    }
    screen.key(pressed);
    assert_eq!(screen.told(), [expected]);
}

/// The core says how the plan stands, whatever the form did.
#[test]
fn the_form_of_a_plan_shows_what_the_core_says() {
    let mut screen = opened();
    screen.part(plan_dialog(false));
    screen.key(KeyCode::Char(' '));
    screen.part(plan_dialog(true));
    assert!(screen.draw(BIG).join("\n").contains("(parallel)"));
    screen.part(plan_dialog(false));
    assert!(!screen.draw(BIG).join("\n").contains("(parallel)"));
}

#[test]
fn a_plan_that_was_put_away_says_how_it_comes_back() {
    let mut screen = opened();
    let hint = format!("Plan {}", key::PLAN_TOGGLE.label);
    for has_plan in [true, false] {
        screen.part(SessionPart::Status(Status {
            has_plan,
            ..Status::default()
        }));
        assert_eq!(screen.text().contains(&hint), has_plan);
        screen.told();
        // A plugin has the same key.
        let toggle = key::PLAN_TOGGLE.to_key_event();
        screen.home.handle(Event::Key(toggle));
        assert_eq!(screen.told(), [SessionAction::Plan]);
    }
}

#[test]
fn a_secret_is_not_seen_while_it_is_typed() {
    let mut screen = opened();
    let field = Some(DialogField {
        prompt: "API key".to_owned(),
        text: String::new(),
        is_secret: true,
    });
    screen.part(SessionPart::Dialog(Some(Dialog {
        field,
        ..dialog(DialogKind::Login, &[])
    })));
    screen.keys("hush");
    let shown = screen.text();
    assert!(shown.contains("API key") && shown.contains("****"));
    assert!(!shown.contains("hush"), "{shown}");
    screen.told();
    screen.key(KeyCode::Enter);
    let text = "hush".to_owned();
    assert_eq!(screen.told(), [in_dialog(DialogAction::Write { text })]);
}

fn said(texts: &[&str]) -> SessionPart {
    let items = texts.iter().map(|text| Item::User {
        text: (*text).to_owned(),
        pictures: 0,
    });
    SessionPart::Items {
        total: texts.len() as u32,
        at: 0,
        items: items.collect(),
    }
}

#[test]
fn the_second_escape_goes_back() {
    let mut screen = opened();
    screen.part(said(&["a question"]));
    screen.key(KeyCode::Esc);
    assert!(screen.told().is_empty());
    assert!(screen.text().contains("again to rewind"));
    screen.key(KeyCode::Esc);
    assert_eq!(screen.told(), [SessionAction::Rewind]);
}

#[test]
fn what_was_said_is_searched() {
    let mut screen = opened();
    screen.part(said(&["about apples", "about pears"]));
    screen.text();
    let search = KeyEvent::new(KeyCode::Char('f'), KeyModifiers::CONTROL);
    screen.home.handle(Event::Key(search));
    screen.keys("pears");
    let rows = screen.draw(SMALL);
    let found = rows
        .iter()
        .filter(|row| row.contains("about pears"))
        .count();
    let other = rows
        .iter()
        .filter(|row| row.contains("about apples"))
        .count();
    assert!(found > other, "{rows:#?}");
    screen.key(KeyCode::Enter);
    assert!(!screen.text().contains(" Search "));
}

/// The worker draws it, and says it again once something was said.
#[test]
fn an_empty_thread_has_a_splash() {
    let mut screen = opened();
    screen.draw(SMALL);
    screen.home.drawn();
    let events = |screen: &mut Screen| {
        let acts = screen.told().into_iter().filter_map(|act| match act {
            SessionAction::Surface { name, event, .. } if name == "splash" => {
                let event: Value = serde_json::from_str(event.text()).unwrap();
                event["type"].as_str().map(str::to_owned)
            }
            _ => None,
        });
        acts.collect::<Vec<_>>()
    };
    assert_eq!(events(&mut screen), ["show"]);
    let state = json!({ "version": 1, "lines": [{ "spans": [{ "text": "welcome" }] }] });
    screen.part(SessionPart::Surface(view::Surface {
        name: "splash".to_owned(),
        id: 0,
        state: serde_json::from_str(&state.to_string()).ok(),
    }));
    assert!(screen.text().contains("welcome"));
    screen.part(said(&["a question"]));
    screen.draw(SMALL);
    screen.home.drawn();
    assert_eq!(events(&mut screen), ["hide"]);
}

fn question() -> Ask {
    let option = |label: &str| view::QuestionOption {
        label: label.to_owned(),
        description: None,
    };
    Ask::Question {
        id: "ask".to_owned(),
        from: None,
        questions: vec![view::Question {
            text: "Which way?".to_owned(),
            takes_many: false,
            options: vec![option("left"), option("right")],
        }],
    }
}

fn answer(label: &str) -> SessionAction {
    SessionAction::Answer {
        ask: "ask".to_owned(),
        answers: Some(vec![vec![label.to_owned()]]),
    }
}

#[test]
fn a_question_is_answered() {
    let mut screen = opened();
    screen.part(SessionPart::Asks(vec![question()]));
    assert!(screen.text().contains("Which way?"));
    screen.key(KeyCode::Down);
    screen.key(KeyCode::Enter);
    assert_eq!(screen.told(), [answer("right")]);
}

impl Screen {
    /// Presses Enter where it is too early to mean the question, however slow the machine is.
    fn early_enter(&mut self) {
        self.home
            .set_early_enter(Some(Instant::now() + Duration::from_secs(3_600)));
        self.key(KeyCode::Enter);
        assert_eq!(self.told(), []);
    }

    fn enter_after_a_moment(&mut self) {
        self.home
            .set_early_enter(Some(Instant::now() - view::MOMENT));
        self.key(KeyCode::Enter);
    }
}

/// A terminal does not say that a key is held.
#[test]
fn an_enter_held_since_before_a_question_does_not_answer_it() {
    let mut screen = opened();
    screen.part(SessionPart::Asks(vec![question()]));
    screen.part(SessionPart::Answers(Answers::Early));
    screen.key(KeyCode::Enter);
    assert_eq!(screen.told(), [SessionAction::Compose(ComposeAction::Send)]);
    screen.part(SessionPart::Answers(Answers::Taken));
    assert!(screen.home.is_enter_early(), "it may be held");
    screen.early_enter();
    screen.enter_after_a_moment();
    assert_eq!(screen.told(), [answer("left")]);
}

fn plan_on_screen() -> SessionPart {
    plan_dialog(false)
}

fn window(state: Option<Value>) -> SessionPart {
    SessionPart::Surface(view::Surface {
        name: "window".to_owned(),
        id: 7,
        state: state.map(|state| serde_json::from_value(state).unwrap()),
    })
}

/// As `/btw` has one: a click beside it closes it.
fn answer_window() -> Value {
    json!({
        "config": {
            "width": { "abs": 40 }, "height": { "abs": 6 }, "anchor": "nw",
            "border": "rounded", "title": "Aside", "title_pos": "left", "footer": [],
            "zindex": 50, "cursor_line": false, "reserved_bottom": 0, "reserved_top": 0,
            "split": "none", "order": 0, "visible": true, "needs_input": false, "stack": false,
            "close_on_click_outside": true,
        },
        "focus": true,
        "buffer": { "version": 1, "lines": [{ "spans": [{ "text": "an answer" }] }] },
        "size": null,
        "cursor": null,
        "cursor_before": null,
        "moves": 0,
    })
}

impl Screen {
    /// What windows of plugins heard, and nothing else was told.
    fn window_heard(&mut self) -> Vec<Value> {
        let heard = self.told().into_iter().map(|act| match act {
            SessionAction::Surface { name, event, .. } if name == "window" => {
                let event: Value = serde_json::from_str(event.text()).unwrap();
                match event["type"].as_str().unwrap() {
                    "key" => event["key"]["code"].clone(),
                    "paste" => event["text"].clone(),
                    kind => json!(kind),
                }
            }
            act => panic!("the window did not get it: {act:?}"),
        });
        heard.filter(|event| event != "resize").collect()
    }

    fn paste(&mut self, text: &str) {
        self.home.handle(Event::Paste(text.to_owned()));
    }

    fn mouse(&mut self, kind: MouseEventKind, (column, row): (u16, u16)) {
        self.home.handle(Event::Mouse(MouseEvent {
            kind,
            column,
            row,
            modifiers: KeyModifiers::NONE,
        }));
    }

    fn click(&mut self, column: u16, row: u16) {
        self.mouse(MouseEventKind::Down(MouseButton::Left), (column, row));
        self.mouse(MouseEventKind::Up(MouseButton::Left), (column, row));
    }

    /// Where this is on screen.
    fn find(&mut self, text: &str) -> (u16, u16) {
        let rows = self.draw(SMALL);
        let mut rows = rows.iter().enumerate();
        let found = rows.find_map(|(row, line)| {
            let before = &line[..line.find(text)?];
            Some((before.chars().count() as u16, row as u16))
        });
        found.unwrap_or_else(|| panic!("no {text}: {}", self.text()))
    }

    /// A conversation of many screens, at its end.
    fn talked(&mut self) {
        let texts: Vec<String> = (0..60).map(|at| format!("message {at} said")).collect();
        let texts: Vec<&str> = texts.iter().map(String::as_str).collect();
        self.part(said(&texts));
        assert!(self.text().contains(LAST));
        self.told();
    }
}

const MENU_ITEM: &str = "YOLO";
const FIRST: &str = "message 0 said";
const LAST: &str = "message 59 said";

/// As in a session of makima.
#[test]
fn the_wheel_with_shift_goes_sideways_in_a_wide_window_only() {
    const WIDE: &str = "0123456789 0123456789 0123456789 0123456789 0123456789";
    let mut screen = opened();
    screen.talked();
    let wheel = |screen: &mut Screen, (column, row): (u16, u16)| {
        for _ in 0..20 {
            screen.home.handle(Event::Mouse(MouseEvent {
                kind: MouseEventKind::ScrollUp,
                column,
                row,
                modifiers: KeyModifiers::SHIFT,
            }));
        }
    };
    let at = screen.find(LAST);
    wheel(&mut screen, at);
    assert!(!screen.text().contains(LAST));
    let mut state = answer_window();
    state["buffer"]["lines"][0]["spans"][0]["text"] = json!(WIDE);
    screen.part(window(Some(state)));
    let (column, row) = screen.find("0123456789 0");
    let before = screen.text();
    screen.home.handle(Event::Mouse(MouseEvent {
        kind: MouseEventKind::ScrollDown,
        column,
        row,
        modifiers: KeyModifiers::SHIFT,
    }));
    let moved = screen.text();
    assert_ne!(moved, before);
    assert!(moved.contains(&WIDE[4..20]), "{moved}");
}

#[test_case(true ; "that_wants_it")]
#[test_case(false ; "that_does_not")]
fn a_click_beside_a_window_closes_one(closes: bool) {
    let mut screen = opened();
    let mut state = answer_window();
    state["config"]["close_on_click_outside"] = json!(closes);
    screen.part(window(Some(state)));
    let (column, row) = screen.find("an answer");
    screen.told();
    screen.click(column, row);
    assert!(!screen.window_heard().contains(&json!("close")), "inside");
    screen.click(SMALL.0 - 1, 1);
    assert_eq!(screen.window_heard().contains(&json!("close")), closes);
}

/// As in makima: a letter is for the message, and the menu goes.
#[test]
fn a_letter_closes_a_menu_and_is_written() {
    let mut screen = opened();
    let menu = json!({ "action": "permission_menu", "anchor": null });
    screen.part(SessionPart::Surface(view::Surface {
        name: "menu".to_owned(),
        id: 0,
        state: Some(serde_json::from_value(menu).unwrap()),
    }));
    assert!(screen.text().contains(MENU_ITEM));
    screen.key(KeyCode::Down);
    assert!(screen.text().contains(MENU_ITEM));
    screen.keys("x");
    assert!(!screen.text().contains(MENU_ITEM));
    let told = screen.told();
    let is_written = |act: &SessionAction| matches!(act, SessionAction::Compose(ComposeAction::Write(written)) if written.text == "x");
    assert!(told.iter().any(is_written), "{told:?}");
}

#[test]
fn a_click_beside_the_search_closes_it() {
    let mut screen = opened();
    screen.talked();
    let search = KeyEvent::new(KeyCode::Char('f'), KeyModifiers::CONTROL);
    screen.home.handle(Event::Key(search));
    let inside = screen.find(" Search ");
    screen.click(inside.0, inside.1);
    assert!(screen.text().contains(" Search "));
    screen.click(0, 1);
    assert!(!screen.text().contains(" Search "));
}

/// The user comes back from the browser with a click on the terminal.
#[test_case(true ; "that_waits")]
#[test_case(false ; "with_a_field")]
fn a_click_beside_a_login_does_not_cancel_it(is_waiting: bool) {
    let mut screen = opened();
    let field = (!is_waiting).then(|| DialogField {
        prompt: "Code".to_owned(),
        text: String::new(),
        is_secret: false,
    });
    screen.part(SessionPart::Dialog(Some(Dialog {
        field,
        is_waiting,
        ..dialog(DialogKind::Login, &[])
    })));
    screen.text();
    screen.told();
    screen.click(0, 1);
    assert_eq!(screen.told(), []);
    screen.key(KeyCode::Esc);
    assert_eq!(screen.told(), [in_dialog(DialogAction::Close)]);
}

/// Clicks may come faster than frames. The second one was not meant for what is below.
#[test]
fn two_clicks_beside_a_list_close_only_that() {
    let mut screen = opened();
    let search = KeyEvent::new(KeyCode::Char('f'), KeyModifiers::CONTROL);
    screen.home.handle(Event::Key(search));
    screen.part(SessionPart::Asks(vec![question()]));
    assert!(screen.text().contains(" Search "));
    screen.told();
    screen.click(0, 1);
    screen.click(0, 1);
    assert_eq!(screen.told(), [cover(false)]);
    let shown = screen.text();
    assert!(!shown.contains(" Search ") && shown.contains("Which way?"));
}

#[test]
fn a_click_closes_nothing_that_came_while_the_button_was_down() {
    let mut screen = opened();
    let search = KeyEvent::new(KeyCode::Char('f'), KeyModifiers::CONTROL);
    screen.home.handle(Event::Key(search));
    screen.text();
    let beside = (0, 1);
    screen.mouse(MouseEventKind::Down(MouseButton::Left), beside);
    screen.part(SessionPart::Dialog(Some(dialog(DialogKind::Login, &[]))));
    screen.text();
    screen.told();
    screen.mouse(MouseEventKind::Up(MouseButton::Left), beside);
    assert_eq!(screen.told(), []);
}

#[test]
fn the_scrollbar_is_dragged() {
    let mut screen = opened();
    screen.talked();
    let bar = SMALL.0 - 1;
    let bottom = screen.find(LAST).1;
    screen.mouse(MouseEventKind::Down(MouseButton::Left), (bar, bottom));
    screen.mouse(MouseEventKind::Drag(MouseButton::Left), (bar, 0));
    assert!(screen.text().contains(FIRST), "{}", screen.text());
    screen.mouse(MouseEventKind::Up(MouseButton::Left), (bar, 0));
    screen.mouse(MouseEventKind::Drag(MouseButton::Left), (bar, bottom));
    assert!(screen.text().contains(FIRST), "it was let go");
}

/// Escape is for the scrolling then, and for nothing else.
#[test]
fn the_middle_button_scrolls_until_a_key() {
    let mut screen = opened();
    screen.talked();
    let at = screen.find(LAST);
    screen.mouse(MouseEventKind::Down(MouseButton::Middle), at);
    assert!(!screen.text().contains(LAST), "its anchor is on the text");
    screen.key(KeyCode::Esc);
    assert!(screen.text().contains(LAST));
    assert!(!screen.text().contains("again to rewind"));
}

/// In the conversation the letter under the mouse is selected too, as in makima.
#[test_case("some words", "some" ; "in_the_field")]
#[test_case(LAST, "messa" ; "in_the_conversation")]
fn what_the_mouse_selects_is_copied(text: &str, selected: &str) {
    let mut screen = opened();
    screen.talked();
    screen.keys("some words");
    let (column, row) = screen.find(text);
    screen.told();
    screen.mouse(MouseEventKind::Down(MouseButton::Left), (column, row));
    screen.mouse(MouseEventKind::Drag(MouseButton::Left), (column + 4, row));
    screen.text();
    assert!(screen.home.take_copied().is_empty());
    screen.mouse(MouseEventKind::Up(MouseButton::Left), (column + 4, row));
    screen.text();
    assert_eq!(screen.home.take_copied(), [selected]);
}

/// The wheel is for what it is over, as in a session of makima.
#[test]
fn the_wheel_scrolls_beside_a_question_too() {
    let mut screen = opened();
    screen.talked();
    screen.part(SessionPart::Asks(vec![question()]));
    let at = screen.find(LAST);
    for _ in 0..20 {
        screen.mouse(MouseEventKind::ScrollUp, at);
    }
    assert!(!screen.text().contains(LAST));
    assert!(screen.text().contains("Which way?"));
}

#[test_case(SessionPart::Asks(vec![question()]) ; "a_question")]
#[test_case(plan_on_screen() ; "a_plan")]
fn a_window_goes_before_what_is_asked(asked: SessionPart) {
    for is_first in [true, false] {
        let mut screen = opened();
        screen.part(window(Some(answer_window())));
        if is_first {
            screen.part(asked.clone());
        } else {
            screen.part(window(None));
            screen.part(asked.clone());
            screen.part(window(Some(answer_window())));
        }
        screen.text();
        screen.told();
        for key in [KeyCode::Down, KeyCode::Enter, KeyCode::Esc] {
            screen.key(key);
        }
        screen.paste("pasted");
        assert_eq!(screen.window_heard(), ["down", "enter", "esc", "pasted"]);
        screen.click(SMALL.0 - 1, 1);
        assert_eq!(screen.told()[1..], [cover(false)]);
        screen.part(window(None));
        assert!(screen.home.is_enter_early());
        screen.part(SessionPart::Answers(Answers::Taken));
        screen.early_enter();
    }
}

#[test_case(SessionPart::Asks(vec![question()]) ; "a_question")]
#[test_case(SessionPart::Asks(vec![permission()]) ; "a_permission")]
#[test_case(plan_on_screen() ; "a_plan")]
fn what_is_above_an_ask_has_the_keys(asked: SessionPart) {
    let mut screen = opened();
    let search = KeyEvent::new(KeyCode::Char('f'), KeyModifiers::CONTROL);
    screen.home.handle(Event::Key(search));
    screen.told();
    screen.part(asked);
    assert_eq!(screen.told(), [cover(true)]);
    screen.keys("y1");
    screen.paste("23");
    screen.key(KeyCode::Down);
    assert_eq!(screen.told(), []);
    assert!(screen.text().contains("y123"), "{}", screen.text());
    screen.key(KeyCode::Esc);
    assert_eq!(screen.told(), [cover(false)]);
    assert!(screen.home.is_enter_early());
    screen.part(SessionPart::Answers(Answers::Taken));
    screen.early_enter();
}

fn cover(is_covered: bool) -> SessionAction {
    SessionAction::Cover { is_covered }
}

impl Screen {
    fn open_menu(&mut self) {
        let menu = json!({ "action": "permission_menu", "anchor": null });
        self.part(SessionPart::Surface(view::Surface {
            name: "menu".to_owned(),
            id: 0,
            state: Some(serde_json::from_value(menu).unwrap()),
        }));
    }

    fn open_search(&mut self) {
        let search = KeyEvent::new(KeyCode::Char('f'), KeyModifiers::CONTROL);
        self.home.handle(Event::Key(search));
    }

    fn told_an_answer(&mut self) -> bool {
        let told = self.told();
        told.iter()
            .any(|act| matches!(act, SessionAction::Permit { .. }))
    }
}

#[test]
fn an_enter_without_a_message_leaves_what_was_put_off() {
    let mut screen = opened();
    screen.part(SessionPart::Asks(vec![question()]));
    let defer = KeyEvent::new(KeyCode::Char('m'), KeyModifiers::ALT);
    screen.home.handle(Event::Key(defer));
    screen.key(KeyCode::Enter);
    assert!(!screen.text().contains("Which way?"));
    screen.keys("hi");
    screen.key(KeyCode::Enter);
    assert!(screen.text().contains("Which way?"));
}

/// The first row is not there yet, and a debug build counted too far.
#[test]
fn a_click_in_an_empty_thread_does_nothing() {
    let mut screen = opened();
    screen.text();
    screen.click(SMALL.0 / 2, SMALL.1 / 2);
    assert_eq!(screen.told(), []);
}

/// asks-10. The second Enter sent what was half written.
#[test]
fn an_enter_right_behind_an_answer_sends_nothing() {
    let mut screen = opened();
    screen.keys("half");
    screen.part(SessionPart::Asks(vec![question()]));
    screen.told();
    screen.key(KeyCode::Enter);
    assert_eq!(screen.told(), [answer("left")]);
    screen.part(SessionPart::Asks(Vec::new()));
    for _ in 0..2 {
        screen.key(KeyCode::Enter);
    }
    assert_eq!(screen.told(), []);
    screen.keys("!");
    screen.told();
    screen.key(KeyCode::Enter);
    assert_eq!(screen.told(), [SessionAction::Compose(ComposeAction::Send)]);
}

/// asks-10. The letter that closed the menu, and the one after the search, allowed the command.
#[test_case(Screen::open_menu, false ; "a_menu_closed_by_the_letter")]
#[test_case(Screen::open_menu, true ; "a_menu")]
#[test_case(Screen::open_search, true ; "the_search")]
fn what_comes_up_anew_takes_no_answer_for_a_moment(open: fn(&mut Screen), is_closed: bool) {
    let mut screen = opened();
    open(&mut screen);
    screen.part(SessionPart::Asks(vec![permission()]));
    if is_closed {
        screen.key(KeyCode::Esc);
        let at = screen.find("y Allow");
        screen.click(at.0, at.1);
        assert!(!screen.told_an_answer());
    }
    screen.keys("y");
    assert!(!screen.told_an_answer());
    screen.part(SessionPart::Answers(Answers::Taken));
    let at = screen.find("y Allow");
    screen.click(at.0, at.1);
    assert!(screen.told_an_answer());
}

/// It is drawn above that, and the list would show what is typed for the login.
#[test]
fn a_login_goes_before_a_list() {
    let mut screen = opened();
    let menu = json!({ "action": "model_picker", "anchor": null });
    screen.part(SessionPart::Surface(view::Surface {
        name: "menu".to_owned(),
        id: 0,
        state: Some(serde_json::from_value(menu).unwrap()),
    }));
    let field = Some(DialogField {
        prompt: "API key".to_owned(),
        text: String::new(),
        is_secret: true,
    });
    screen.part(SessionPart::Dialog(Some(Dialog {
        field,
        ..dialog(DialogKind::Login, &[])
    })));
    screen.told();
    screen.keys("zq");
    screen.paste("xj");
    let shown = screen.draw(BIG).join("\n");
    assert!(!shown.contains("zq"), "{shown}");
    screen.key(KeyCode::Enter);
    let text = "zqxj".to_owned();
    assert_eq!(screen.told(), [in_dialog(DialogAction::Write { text })]);
}

#[test]
fn an_enter_right_after_what_was_above_a_question_does_not_answer_it() {
    let mut screen = opened();
    screen.part(SessionPart::Asks(vec![question()]));
    screen.part(SessionPart::Dialog(Some(dialog(
        DialogKind::Rewind,
        &["one"],
    ))));
    screen.key(KeyCode::Down);
    screen.part(SessionPart::Dialog(None));
    screen.told();
    assert!(screen.home.is_enter_early(), "the core closed it");
    screen.part(SessionPart::Answers(Answers::Taken));
    screen.early_enter();
    screen.enter_after_a_moment();
    assert_eq!(screen.told(), [answer("left")]);
}

#[test]
fn what_waits_can_be_deleted_and_edited() {
    let mut screen = opened();
    let queued = ["first", "second"].map(|text| Queued {
        id: text.to_owned(),
        text: text.to_owned(),
        pictures: 0,
        goes_in: Some("goes in later".to_owned()),
    });
    screen.part(SessionPart::Waiting(Waiting {
        queued: queued.into(),
        ..Waiting::default()
    }));
    assert!(screen.row("first").contains("goes in later"));
    screen.keys("/queue");
    screen.key(KeyCode::Enter);
    assert!(screen.text().contains("e to edit"));
    screen.told();
    screen.key(KeyCode::Down);
    screen.keys("e");
    let id = "second".to_owned();
    assert_eq!(screen.told(), [SessionAction::EditQueued { id }]);
    assert!(!screen.text().contains("e to edit"));
}

fn waiting(texts: &[&str]) -> SessionPart {
    let queued = texts.iter().map(|text| Queued {
        id: (*text).to_owned(),
        text: (*text).to_owned(),
        pictures: 0,
        goes_in: None,
    });
    SessionPart::Waiting(Waiting {
        queued: queued.collect(),
        ..Waiting::default()
    })
}

/// Messages go in while the user has one of them selected.
#[test_case(&["second", "third"] ; "that_still_waits")]
#[test_case(&["third"] ; "that_went_in")]
#[test_case(&[] ; "that_went_in_last")]
fn a_key_is_for_the_message_that_was_selected(left: &[&str]) {
    let mut screen = opened();
    screen.part(waiting(&["first", "second", "third"]));
    screen.keys("/queue");
    screen.key(KeyCode::Enter);
    screen.key(KeyCode::Down);
    screen.told();
    screen.part(waiting(left));
    screen.key(KeyCode::Enter);
    let id = "second".to_owned();
    assert_eq!(screen.told(), [SessionAction::DeleteQueued { id }]);
}

#[test]
fn deleting_goes_on_with_the_next_message() {
    let mut screen = opened();
    screen.part(waiting(&["first", "second", "third"]));
    screen.keys("/queue");
    screen.key(KeyCode::Enter);
    screen.told();
    screen.key(KeyCode::Down);
    for (deleted, left) in [
        ("second", &["first", "third"][..]),
        ("third", &["first"]),
        ("first", &[]),
    ] {
        screen.key(KeyCode::Enter);
        let id = deleted.to_owned();
        assert_eq!(screen.told(), [SessionAction::DeleteQueued { id }]);
        screen.part(waiting(left));
    }
    screen.keys("x");
    assert!(screen.text().contains("x"));
    assert!(matches!(
        screen.told()[..],
        [SessionAction::Compose(ComposeAction::Write(_))]
    ));
}

/// The same key closes the search, and is pressed twice or held a little too long.
#[test]
fn an_escape_that_closes_something_else_does_not_stop_the_agent() {
    let mut screen = opened();
    let is_working = true;
    screen.part(SessionPart::Status(Status {
        is_working,
        failure: None,
        has_plan: false,
    }));
    let search = KeyEvent::new(KeyCode::Char('f'), KeyModifiers::CONTROL);
    screen.home.handle(Event::Key(search));
    screen.key(KeyCode::Esc);
    let long_ago = Instant::now() - view::MOMENT;
    let not_yet = Instant::now() + Duration::from_secs(3_600);
    screen.home.set_escaped(Some(not_yet));
    screen.key(KeyCode::Esc);
    assert!(!screen.told().contains(&SessionAction::Escape));
    screen.home.set_escaped(Some(long_ago));
    screen.key(KeyCode::Esc);
    assert_eq!(screen.told(), [SessionAction::Escape]);
}

/// A plugin's `/new` may never end, and the user can go on here.
#[test]
fn escape_stays_behind_a_new_that_runs() {
    let mut screen = opened();
    screen.part(SessionPart::Waiting(Waiting {
        leaving: Some("/new".to_owned()),
        ..Waiting::default()
    }));
    assert!(screen.text().contains("waiting for /new"));
    screen.key(KeyCode::Esc);
    assert_eq!(screen.told(), [SessionAction::Stay]);
}

/// The first key would otherwise leave a thread that works.
#[test_case(true, SessionAction::Stop, 1 ; "that works")]
#[test_case(false, SessionAction::Stop, 0 ; "that rests")]
fn an_interrupt_stops_a_thread_first(is_working: bool, act: SessionAction, stops: usize) {
    let mut screen = opened();
    screen.part(SessionPart::Status(Status {
        is_working,
        failure: None,
        has_plan: false,
    }));
    let interrupt = KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL);
    screen.home.handle(Event::Key(interrupt));
    let acted = screen.acted();
    let stop = |action: &&Action| matches!(action, Action::Thread { act: it, .. } if *it == act);
    assert_eq!(acted.iter().filter(stop).count(), stops);
    let is_left = matches!(acted.last(), Some(Action::Leave { .. }));
    assert_eq!(is_left, !is_working);
}

#[test]
fn a_thread_without_its_folder_says_what_brings_it_back() {
    let mut world = world();
    world.threads[0].is_read_only = true;
    let mut screen = Screen::of(world);
    screen.key(KeyCode::Enter);
    screen.part(SessionPart::Link(SessionLink::ReadOnly));
    let shown = screen.draw(BIG).join("\n");
    assert!(shown.contains("Press l to say where it is now"), "{shown}");
    screen.keys("l");
    assert!(screen.text().contains("Its new folder there"));
}

/// `c` alone would copy the project again.
#[test]
fn only_a_plain_key_brings_a_folder_back() {
    let mut world = world();
    let thread = &mut world.threads[1];
    thread.is_read_only = true;
    thread.state = ThreadState::Resting;
    world.projects[0].missing = vec![LAPTOP.to_owned()];
    let read_only = |screen: &mut Screen| {
        screen.key(KeyCode::Down);
        screen.key(KeyCode::Enter);
        let (thread, part) = ("two".to_owned(), SessionPart::Link(SessionLink::ReadOnly));
        screen.show(View::Thread { thread, part });
        screen.acted();
    };
    let copies = |screen: &mut Screen| {
        let acted = screen.acted();
        let is_copy =
            |act: &Action| matches!(act, Action::Ask { method, .. } if method == PLAN_COPY);
        (acted.iter().any(is_copy), acted.last().cloned())
    };
    let control = |key| Event::Key(KeyEvent::new(KeyCode::Char(key), KeyModifiers::CONTROL));

    let mut screen = Screen::of(world.clone());
    read_only(&mut screen);
    screen.home.handle(control('f'));
    screen.keys("cache");
    assert!(!copies(&mut screen).0);
    assert!(screen.text().contains("cache"));

    let mut screen = Screen::of(world.clone());
    read_only(&mut screen);
    screen.home.handle(control('c'));
    let (is_copied, last) = copies(&mut screen);
    assert!(!is_copied && matches!(last, Some(Action::Leave { .. })));

    let mut screen = Screen::of(world);
    read_only(&mut screen);
    screen.keys("c");
    assert!(copies(&mut screen).0);
}

/// Many terminals paste the end of a line as a carriage return.
#[test_case(false ; "into_a_thread")]
#[test_case(true ; "into_the_form")]
fn pasted_lines_stay_lines(in_the_form: bool) {
    let mut screen = if in_the_form {
        let mut screen = Screen::of(world());
        screen.form(&form(Placement::Primary));
        screen
    } else {
        opened()
    };
    screen.acted();
    screen
        .home
        .handle(Event::Paste("one\rtwo\r\nthree".to_owned()));
    let written = screen.acted().into_iter().find_map(|action| match action {
        Action::Thread {
            act: SessionAction::Compose(ComposeAction::Write(written)),
            ..
        }
        | Action::NewThread(NewThreadAction::Write(written)) => Some(written.text),
        _ => None,
    });
    assert_eq!(written.unwrap(), "one\ntwo\nthree");
}

fn lost(reason: &str) -> Contact {
    Contact::Lost {
        since: Time(now_millis()),
        reason: reason.to_owned(),
    }
}

#[test_case(Contact::Connecting, false, &[LOOKING] ; "at first")]
#[test_case(
    lost("no ukai daemon runs; start one"), false,
    &[NO_DAEMON, "No ukai daemon runs; start one"] ; "none"
)]
#[test_case(lost("closed"), true, &[DAEMON_LOST, "closed", "makima ukai daemon"] ; "gone")]
fn without_a_daemon_there_is_one_page(contact: Contact, was_connected: bool, expected: &[&str]) {
    let mut screen = Screen::of(World {
        contact,
        was_connected,
        ..world()
    });
    let shown = screen.text();
    for text in expected {
        assert!(shown.contains(text), "{text}: {shown}");
    }
    assert!(!shown.contains("fix the tests"));
    screen.keys("n");
    assert!(screen.acted().is_empty(), "no key leads away");
    assert!(matches!(screen.key(KeyCode::Char('q')), Some(Go::Quit)));
}

#[test]
fn a_project_shows_where_it_is_and_what_is_gone() {
    let mut world = world();
    world.projects[0].missing = vec![LAPTOP.to_owned()];
    world.projects[0].copying = vec![Copying {
        machine: "tablet-id".to_owned(),
        bytes: 1,
        total: 2,
    }];
    let mut screen = Screen::of(world);
    screen.key(KeyCode::Char('2'));
    let primary = screen.row("primary");
    assert!(primary.contains("desk") && primary.contains(FOLDER));
    assert!(screen.row("/copies/shop").contains("its folder is gone"));
    assert!(screen.row("tablet-i").contains("copying 50%"));
}

#[test]
fn a_selected_copy_says_where_it_came_from() {
    let mut screen = Screen::of(world());
    screen.key(KeyCode::Char('2'));
    screen.key(KeyCode::Down);
    assert!(!screen.text().contains("from desk"));
    screen.key(KeyCode::Down);
    let about = screen.row("from desk");
    assert!(about.contains("laptop:/copies/shop · copied "), "{about}");
}

fn revocation(fates: &[(&str, bool)], is_asking: bool) -> View {
    let keeps = fates.iter().any(|(_, is_kept)| *is_kept);
    let fates = fates.iter().map(|(key, is_kept)| Fate {
        key: (*key).to_owned(),
        label: format!("Keep {key}"),
        is_kept: *is_kept,
    });
    View::Revocation(Some(Revocation {
        machine: DESK.to_owned(),
        name: "desk".to_owned(),
        fates: fates.collect(),
        goes_on: REVOKED_THREADS_GO_ON.to_owned(),
        after_keeping: keeps.then(|| KEPT_ENROLL_AGAIN.to_owned()),
        is_asking,
    }))
}

fn revoke(act: RevokeAction) -> Vec<Action> {
    vec![Action::Revoke(act)]
}

#[test]
fn a_revocation_asks_what_happens_to_the_others() {
    let mut screen = Screen::of(world());
    screen.show(revocation(&[("tablet", false), ("camera", true)], false));
    let shown = screen.text();
    assert!(shown.contains("Revoke desk?"), "{shown}");
    assert!(shown.contains("Keep tablet") && shown.contains("Keep camera"));
    assert!(shown.contains(REVOKED_THREADS_GO_ON), "{shown}");
    let words = |text: &str| text.split_whitespace().collect::<Vec<_>>().join(" ");
    let inside = words(&shown.replace('│', " "));
    assert!(inside.contains(KEPT_ENROLL_AGAIN), "{shown}");
    screen.key(KeyCode::Down);
    screen.keys(" ");
    let key = "camera".to_owned();
    let is_kept = false;
    assert_eq!(
        screen.acted(),
        revoke(RevokeAction::Choose { key, is_kept })
    );
    screen.show(revocation(&[("tablet", false), ("camera", false)], true));
    assert!(screen.text().contains("Asking what that changes"));
    screen.key(KeyCode::Enter);
    assert_eq!(screen.acted(), revoke(RevokeAction::Confirm));
    screen.show(View::Revocation(None));
    assert!(!screen.text().contains("Revoke desk?"));
}

#[test_case(KeyCode::Char('y'), RevokeAction::Confirm)]
#[test_case(KeyCode::Char('n'), RevokeAction::Close)]
#[test_case(KeyCode::Esc, RevokeAction::Close)]
fn a_revocation_without_consequences_only_asks_for_a_yes(key: KeyCode, expected: RevokeAction) {
    let mut screen = Screen::of(world());
    screen.show(revocation(&[], false));
    let asked = screen.text();
    assert!(asked.contains("Revoke this machine?") && !asked.contains("Space"));
    // It is wrapped, so its lines have the frame between them.
    assert!(asked.contains("Threads that it"), "{asked}");
    screen.key(key);
    assert_eq!(screen.acted(), revoke(expected));
}

#[test_case(BIG, true ; "big")]
#[test_case(SMALL, false ; "small")]
fn a_device_is_added_with_a_code_or_with_its_text(size: (u16, u16), has_room: bool) {
    const TICKET: &str = "ukai1abc";
    let invitation = Invitation {
        ticket: TICKET.to_owned(),
        phone_ticket: String::new(),
        url: None,
        qr: vec!["#.".repeat(28) + "#"; 57],
    };
    let code = qr_lines(&invitation.qr);
    let mut screen = Screen::of(world());
    screen.home.take(Answer::Invitation(invitation));
    let rows = screen.draw(size);
    let shown = rows.join("\n");
    let drawn = rows.windows(code.len()).any(|rows| {
        let mut both = rows.iter().zip(&code);
        both.all(|(row, line)| row.contains(line.as_str()))
    });
    assert_eq!(drawn, has_room, "{shown}");
    assert_eq!(shown.contains("make this window larger"), !has_room);
    assert!(shown.contains(&format!("makima ukai enroll {TICKET}")));
    assert!(shown.contains("copy the command"), "{shown}");
}

/// The machine with the copy says what would be lost with it. A daemon too old to look says nothing of
/// it, and the copy can be removed all the same.
#[test_case(Ok(ONLY_THERE), ONLY_THERE ; "as it is")]
#[test_case(Err(NO_SUCH_METHOD), &work_not_known(NO_SUCH_METHOD) ; "or that it is not known")]
fn removing_a_copy_names_the_folder_that_goes_and_what_is_only_there(
    looked: Result<&str, &str>,
    says: &str,
) {
    let mut screen = Screen::of(world());
    screen.key(KeyCode::Char('2'));
    screen.key(KeyCode::Down);
    screen.key(KeyCode::Down);
    screen.keys("x");
    let (question, asked) = screen.asked(LOOK_AT_COPY);
    assert_eq!(asked["machine"], LAPTOP);
    screen.answer(question, looked.map(|said| json!(said)));
    let shown = screen.draw(BIG).join("\n");
    assert!(shown.contains("laptop:/copies/shop"), "{shown}");
    assert!(shown.contains("is deleted"), "{shown}");
    assert!(shown.contains(says), "{shown}");
    screen.keys("y");
    let (_, removed) = screen.asked(REMOVE_COPY);
    assert_eq!(removed["path"], "/copies/shop");
}

#[test_case("/work/other", true ; "of nobody")]
#[test_case(FOLDER, true ; "of another machine's project")]
#[test_case("/copies/shop/src", false ; "inside of a copy")]
#[test_case("/", false ; "root")]
fn an_unknown_folder_is_offered(cwd: &str, offered: bool) {
    let mut screen = Screen::at(cwd, world());
    assert_eq!(screen.text().contains("is not a project yet"), offered);
}

fn plugins(entries: Vec<EntryInfo>) -> Answer {
    let problem = None;
    Answer::Plugins(Ok(PluginsInfo { entries, problem }))
}

#[test]
fn a_prompt_of_one_line_takes_all_that_is_pasted() {
    let mut screen = Screen::of(world());
    screen.key(KeyCode::Char('m'));
    screen
        .home
        .handle(Event::Paste("fix it\nand test it\n".to_owned()));
    assert!(screen.text().contains("fix it and test it"));
}

#[test]
fn plugins_that_are_not_known_are_not_none() {
    let mut screen = Screen::of(world());
    screen
        .home
        .take(Answer::Plugins(Err("no answer".to_owned())));
    screen.key(KeyCode::Char('4'));
    assert!(screen.text().contains("no answer"));
    screen.home.take(plugins(Vec::new()));
    assert!(!screen.text().contains("no answer"));
}

/// The core keeps the pictures of a draft while the thread is left.
#[test]
fn a_picture_gets_a_number_that_no_other_one_has() {
    let mut screen = opened();
    let picture = view::Attached {
        id: 1,
        name: "before.png".to_owned(),
        is_read: true,
    };
    screen.part(SessionPart::Draft(Draft {
        pictures: vec![picture],
        ..Draft::default()
    }));
    screen.acted();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("one.png");
    fs::write(&path, "").unwrap();
    let path = path.display().to_string();
    screen.home.handle(Event::Paste(format!("look at\n{path}")));
    let attached = |screen: &mut Screen| {
        let ids = screen.told().into_iter().filter_map(|act| match act {
            SessionAction::Compose(ComposeAction::Attach { id, .. }) => Some(id),
            _ => None,
        });
        ids.collect::<Vec<_>>()
    };
    assert!(attached(&mut screen).is_empty(), "words are no picture");
    screen.home.handle(Event::Paste(path));
    assert_eq!(attached(&mut screen), [2]);
}

#[test]
fn a_plugin_shows_what_is_wrong_with_it() {
    let mut screen = Screen::of(world());
    let entries = vec![EntryInfo {
        path: "group/child".to_owned(),
        package: "mine".to_owned(),
        state: EntryState::Failed,
        released: false,
        diagnostic: Some("line one\nline two".to_owned()),
    }];
    screen.home.take(plugins(entries));
    screen.key(KeyCode::Char('4'));
    assert!(screen.row("group/child").contains("failed"));
    screen.key(KeyCode::Enter);
    assert!(screen.text().contains("line two"));
}

#[test_case(EntryState::Inactive, "waiting")]
#[test_case(EntryState::Loading, "starting")]
#[test_case(EntryState::Unloading, "stopping")]
#[test_case(EntryState::Quarantined, "quarantined")]
fn a_plugin_has_the_state_that_the_command_line_shows(state: EntryState, expected: &str) {
    let mut screen = Screen::of(world());
    let entries = vec![EntryInfo {
        path: "group/child".to_owned(),
        package: "mine".to_owned(),
        state,
        released: false,
        diagnostic: None,
    }];
    screen.home.take(plugins(entries));
    screen.key(KeyCode::Char('4'));
    assert!(screen.row("group/child").contains(expected));
}

fn form(placement: Placement) -> NewThread {
    NewThread {
        project: Some(SHOP.to_owned()),
        machine: Some(DESK.to_owned()),
        machines: vec![MachineChoice {
            machine: DESK.to_owned(),
            name: "desk".to_owned(),
            placement,
        }],
        ..NewThread::default()
    }
}

fn plan(confirm: Option<&str>) -> Value {
    json!(CopyPlan {
        from: DESK.to_owned(),
        path: "/copies/shop".to_owned(),
        files: 1,
        bytes: 1,
        warnings: vec![WARNING.to_owned()],
        confirm: confirm.map(str::to_owned),
    })
}

fn written(revision: u32, text: &str, caret: u32) -> NewThreadAction {
    NewThreadAction::Write(Written {
        revision,
        text: text.to_owned(),
        caret,
    })
}

#[test]
fn a_form_starts_on_the_project_of_the_folder() {
    let mut screen = Screen::at("/copies/shop/src", world());
    screen.keys("n");
    let project = Some(SHOP.to_owned());
    assert_eq!(screen.chosen(), [NewThreadAction::Open { project }]);
    screen.form(&form(Placement::Primary));
    let shown = screen.text();
    assert!(
        shown.contains("shop ▾") && !shown.contains(NO_PROJECT),
        "{shown}"
    );
}

/// Both write into the field, and the core goes first.
#[test]
fn the_core_replaces_the_text_only_with_a_new_revision() {
    let mut screen = Screen::of(world());
    let mut form = form(Placement::Primary);
    form.field = view::Field {
        revision: 1,
        text: "é!".to_owned(),
        caret: 1,
    };
    screen.form(&form);
    screen.keys("ab");
    assert_eq!(
        screen.chosen(),
        [written(1, "éa!", 2), written(1, "éab!", 3)]
    );
    form.problem = Some(REASON.to_owned());
    screen.form(&form);
    assert!(screen.row("éab!").contains("éab!") && screen.text().contains(REASON));

    form.field = view::Field {
        revision: 2,
        text: "short".to_owned(),
        caret: 5,
    };
    screen.form(&form);
    screen.keys("er");
    let shown = screen.text();
    assert!(
        shown.contains("shorter") && !shown.contains("éab"),
        "{shown}"
    );
    assert_eq!(screen.chosen().last(), Some(&written(2, "shorter", 7)));
    screen.key(KeyCode::Enter);
    assert_eq!(screen.chosen(), [NewThreadAction::Start]);
}

/// The first of them was typed for the thread, and would start one with what is half written.
#[test]
fn an_enter_behind_new_starts_no_thread() {
    let mut screen = opened();
    screen.show(View::Go(Place::NewThread));
    let mut form = form(Placement::Primary);
    form.field = view::Field {
        revision: 1,
        text: "half".to_owned(),
        caret: 4,
    };
    screen.form(&form);
    screen.chosen();
    screen.key(KeyCode::Enter);
    screen.keys("er");
    screen.key(KeyCode::Enter);
    let is_start = |act: &NewThreadAction| *act == NewThreadAction::Start;
    assert!(!screen.chosen().iter().any(is_start));
    assert!(screen.text().contains("halfer"));
    screen.home.pass_a_moment();
    screen.key(KeyCode::Enter);
    assert_eq!(screen.chosen(), [NewThreadAction::Start]);
}

#[test]
fn a_mention_can_be_picked_while_it_is_typed() {
    let mut screen = Screen::of(world());
    let mut form = form(Placement::Primary);
    let choice = |label: &str| view::Choice {
        label: label.to_owned(),
        detail: String::new(),
    };
    form.choices = vec![choice("@node:desk"), choice("@node:laptop")];
    screen.form(&form);
    assert!(screen.text().contains("@node:laptop"));
    screen.key(KeyCode::Down);
    screen.key(KeyCode::Tab);
    assert_eq!(screen.chosen(), [NewThreadAction::Take { choice: 1 }]);
    screen.key(KeyCode::Esc);
    assert!(!screen.text().contains("@node:laptop"));
    assert!(screen.chosen().is_empty(), "only the choices are closed");
    screen.key(KeyCode::Esc);
    assert_eq!(screen.chosen(), [NewThreadAction::Close]);
}

#[test]
fn nothing_is_typed_while_a_thread_starts() {
    let mut screen = Screen::of(world());
    let starting = NewThread {
        is_starting: true,
        ..form(Placement::Primary)
    };
    screen.form(&starting);
    screen.home.handle(Event::Paste("later".to_owned()));
    screen.keys("more");
    assert!(screen.chosen().is_empty());
    screen.key(KeyCode::Esc);
    assert_eq!(screen.chosen(), [NewThreadAction::Close]);
}

#[test_case(Placement::Primary => "desk · primary")]
#[test_case(Placement::HasCopy => "desk · has copy")]
#[test_case(Placement::WillCopy { bytes: Some(3 << 20) } => "desk · will copy · 3.0 MiB")]
#[test_case(Placement::Offline => "desk · offline")]
#[test_case(Placement::Scratch => "desk")]
fn the_machine_says_what_it_takes_to_run_there(placement: Placement) -> String {
    let mut screen = Screen::of(world());
    screen.form(&form(placement));
    let row = screen.row(" Machine ");
    let place = row.split_once("Machine").unwrap().1;
    place.split_once('▾').unwrap().0.trim().to_owned()
}

#[test]
fn an_open_list_of_machines_follows_what_the_core_learns() {
    let mut screen = Screen::of(world());
    screen.form(&form(Placement::WillCopy { bytes: None }));
    screen.key(KeyCode::BackTab);
    screen.key(KeyCode::BackTab);
    screen.key(KeyCode::Enter);
    assert!(!screen.text().contains("3.0 MiB"));
    let bytes = Some(3 << 20);
    screen.form(&form(Placement::WillCopy { bytes }));
    assert_eq!(screen.text().matches("will copy · 3.0 MiB").count(), 2);
    screen.key(KeyCode::Enter);
    let machine = Some(DESK.to_owned());
    assert_eq!(screen.chosen(), [NewThreadAction::Machine { machine }]);
}

/// A machine may take seconds to tell its models.
#[test]
fn models_that_come_late_meet_what_was_typed() {
    let mut screen = Screen::of(world());
    let mut form = form(Placement::Primary);
    screen.form(&form);
    screen.key(KeyCode::BackTab);
    screen.key(KeyCode::Enter);
    assert_eq!(
        screen.chosen(),
        [NewThreadAction::Models { refresh: false }]
    );
    let shown = screen.text();
    assert!(shown.contains(ASKING_MODELS) && shown.contains("Ctrl+R refresh"));
    screen.keys("slow");
    let models = ["mock/fast", "mock/slow"].map(|id| Model {
        id: id.to_owned(),
        provider: "mock".to_owned(),
    });
    form.models = Some(models.into());
    screen.form(&form);
    let shown = screen.text();
    assert!(
        shown.contains("mock/slow") && !shown.contains("mock/fast"),
        "{shown}"
    );
    assert!(!shown.contains(ASKING_MODELS));

    let refresh = KeyEvent::new(KeyCode::Char('r'), KeyModifiers::CONTROL);
    screen.home.handle(Event::Key(refresh));
    assert_eq!(screen.chosen(), [NewThreadAction::Models { refresh: true }]);
    screen.key(KeyCode::Enter);
    let model = Some("mock/slow".to_owned());
    assert_eq!(screen.chosen(), [NewThreadAction::Model { model }]);
}

fn copy_first() -> StartQuestion {
    StartQuestion::Copy {
        from: DESK.to_owned(),
        files: 7,
        bytes: 1,
        warnings: vec![WARNING.to_owned()],
        question: Some(QUESTION.to_owned()),
    }
}

fn choose_source() -> StartQuestion {
    StartQuestion::ChooseSource {
        reason: REASON.to_owned(),
        copies: vec![copy(LAPTOP, "/copies/shop")],
    }
}

/// The form for a new thread has just asked this.
fn asking(question: StartQuestion) -> Screen {
    let mut screen = Screen::of(world());
    screen.form(&NewThread {
        question: Some(question),
        ..form(Placement::Primary)
    });
    screen
}

#[test_case(KeyCode::Enter, SourceAnswer::Copy ; "yes")]
#[test_case(KeyCode::Char('n'), SourceAnswer::No ; "no")]
#[test_case(KeyCode::Esc, SourceAnswer::No ; "closed")]
fn a_copy_that_a_thread_needs_is_asked_about(key: KeyCode, expected: SourceAnswer) {
    let mut screen = asking(copy_first());
    screen.home.pass_a_moment();
    let shown = screen.text();
    for text in ["7 files", "from desk", WARNING, QUESTION] {
        assert!(shown.contains(text), "{text}: {shown}");
    }
    screen.key(key);
    assert_eq!(screen.chosen(), [NewThreadAction::Answer(expected)]);
}

#[test_case(KeyCode::Enter, SourceAnswer::From { machine: LAPTOP.to_owned() } ; "chosen")]
#[test_case(KeyCode::Esc, SourceAnswer::No ; "closed")]
fn another_copy_stands_in_for_a_primary_that_is_offline(key: KeyCode, expected: SourceAnswer) {
    let mut screen = asking(choose_source());
    screen.home.pass_a_moment();
    screen.key(key);
    assert_eq!(screen.chosen(), [NewThreadAction::Answer(expected)]);
}

#[test_case(copy_first() ; "whether_to_copy")]
#[test_case(choose_source() ; "which_copy_to_take")]
fn an_enter_that_was_for_the_form_answers_nothing_that_it_asks(question: StartQuestion) {
    let mut screen = asking(question);
    screen.key(KeyCode::Enter);
    screen.key(KeyCode::Enter);
    assert_eq!(screen.chosen(), []);
    screen.home.pass_a_moment();
    screen.key(KeyCode::Enter);
    let chosen = screen.chosen();
    assert!(
        matches!(chosen.as_slice(), [NewThreadAction::Answer(_)]),
        "{chosen:?}"
    );
}

#[test]
fn a_thread_that_started_is_opened() {
    let mut screen = Screen::of(world());
    screen.form(&form(Placement::Primary));
    screen.show(View::NewThread(None));
    let thread = "new".to_owned();
    screen.show(View::Go(Place::Thread { thread }));
    assert!(screen.text().contains(OPENS));
}

#[test]
fn a_notice_is_told() {
    let mut screen = Screen::of(world());
    screen.show(View::Notice(Notice {
        text: REASON.to_owned(),
        is_error: true,
        thread: None,
        is_kept: false,
    }));
    assert!(screen.text().contains(REASON));
}

/// A stop and a message that nobody confirmed come at once, and each is a line that is longer than
/// the screen is wide.
#[test_case(false ; "above_the_list")]
#[test_case(true ; "in_a_thread")]
fn notices_that_come_together_are_all_seen(in_a_thread: bool) {
    let mut screen = if in_a_thread {
        opened()
    } else {
        Screen::of(world())
    };
    let notice = |begin: &str, end: &str| {
        let middle = "and so on ".repeat(8);
        View::Notice(Notice {
            text: format!("{begin} {middle}{end}"),
            is_error: true,
            thread: None,
            is_kept: false,
        })
    };
    screen.show(notice("stopped?", "look-again"));
    screen.show(notice("arrived?", "send-again"));
    let shown = screen.text();
    for part in ["stopped?", "look-again", "arrived?", "send-again"] {
        assert!(shown.contains(part), "{part}: {shown}");
    }
    screen.key(KeyCode::Down);
    assert!(!screen.text().contains("stopped?"));
}

/// The message would go out half written.
#[test_case(1 ; "that_is_held")]
#[test_case(2 ; "pressed_for_each_box")]
fn an_enter_that_closes_a_box_does_not_reach_the_field(boxes: usize) {
    let mut screen = opened();
    screen.keys("half a mess");
    screen.home.pass_a_moment();
    for text in ["first", "second"].iter().take(boxes) {
        screen.show(View::Notice(Notice {
            text: (*text).to_owned(),
            is_error: false,
            thread: None,
            is_kept: true,
        }));
    }
    screen.home.pass_a_moment();
    screen.told();
    for _ in 0..=boxes {
        screen.key(KeyCode::Enter);
        screen.home.catch_up();
    }
    assert_eq!(screen.told(), []);
    for _ in 1..boxes {
        assert!(screen.text().contains("second"));
        screen.home.pass_a_moment();
        screen.key(KeyCode::Enter);
    }
    screen.home.pass_a_moment();
    screen.key(KeyCode::Enter);
    assert_eq!(screen.told(), [SessionAction::Compose(ComposeAction::Send)]);
}

/// What the user has to do about a machine is too long for its row.
#[test_case(SMALL ; "small")]
#[test_case(BIG ; "big")]
fn the_problem_of_a_machine_is_shown_in_full(size: (u16, u16)) {
    const PROBLEM: &str = "every machine that this one came in through was revoked elsewhere, so it \
        trusts only itself and whom it let in. Enroll it again: run `makima ukai invite` on a \
        machine that you trust, then `makima ukai enroll <TICKET>` here";
    let mut world = world();
    world.machines[0].problem = Some(PROBLEM.to_owned());
    let mut screen = Screen::of(world);
    screen.keys("3");
    let shown = screen.draw(size).join(" ");
    let words = |text: &str| text.split_whitespace().collect::<Vec<_>>().join(" ");
    assert!(words(&shown).contains(PROBLEM), "{shown}");
}

/// The copy to the laptop is gone, and made again.
fn copying(world: World) -> Screen {
    let mut screen = Screen::of(world);
    screen.keys("2");
    screen.key(KeyCode::Down);
    screen.key(KeyCode::Down);
    screen.keys("c");
    screen
}

fn without_a_copy() -> World {
    let mut world = world();
    world.projects[0].missing = vec![LAPTOP.to_owned()];
    world
}

#[test]
fn a_copy_that_needs_no_yes_still_shows_its_warnings() {
    let mut screen = copying(without_a_copy());
    let (question, asked) = screen.asked(PLAN_COPY);
    assert_eq!(asked["to"], LAPTOP);
    screen.answer(question, Ok(plan(None)));
    assert!(screen.text().contains(WARNING));
}

/// As the one below, for somebody who writes in a thread or begins to.
#[test_case(true ; "in_a_word")]
#[test_case(false ; "of_which_it_is_the_first")]
fn a_late_question_does_not_take_a_letter_from_a_thread(writes: bool) {
    let mut screen = copying(without_a_copy());
    let (question, _) = screen.asked(PLAN_COPY);
    screen.keys("1");
    screen.key(KeyCode::Enter);
    screen.part(SessionPart::Link(SessionLink::Ready));
    if writes {
        screen.keys("hell");
    }
    screen.told();
    screen.answer_at_once(question, Ok(plan(Some(QUESTION))));
    assert_eq!(screen.text().contains(QUESTION), !writes);
    screen.keys("y");
    assert!(!screen.text().contains(QUESTION));
    let told = screen.told();
    let Some(SessionAction::Compose(ComposeAction::Write(written))) = told.last() else {
        panic!("{told:?}");
    };
    assert_eq!(written.text, if writes { "helly" } else { "y" });
    screen.home.pass_a_moment();
    assert!(screen.text().contains(QUESTION));
}

/// The next key would answer a question that the user has not even seen.
#[test_case(false ; "in a prompt")]
#[test_case(true ; "in a form")]
fn a_late_question_waits_until_the_user_is_done_typing(in_a_form: bool) {
    let mut screen = copying(without_a_copy());
    let (question, _) = screen.asked(PLAN_COPY);
    screen.keys("1");
    if in_a_form {
        screen.form(&form(Placement::Primary));
    } else {
        screen.keys("m");
    }
    screen.keys("hell");
    screen.answer(question, Ok(plan(Some(QUESTION))));
    screen.keys("y");
    let shown = screen.text();
    assert!(
        shown.contains("helly") && !shown.contains(QUESTION),
        "{shown}"
    );
    screen.key(KeyCode::Esc);
    if in_a_form {
        screen.show(View::NewThread(None));
    }
    screen.home.catch_up();
    assert!(screen.text().contains(QUESTION));
}

#[test]
fn a_copy_from_an_offline_primary_asks_for_another_source() {
    let mut world = without_a_copy();
    world.machines[1].is_online = false;
    world.machines.push(machine("tablet-id", "tablet", false));
    world.projects[0].copies.push(copy("tablet-id", "/shop"));
    let mut screen = copying(world);
    let shown = screen.text();
    assert!(shown.contains("desk is offline"), "{shown}");
    screen.key(KeyCode::Enter);
    let (_, asked) = screen.asked(PLAN_COPY);
    assert_eq!(asked["from"], "tablet-id");
}

/// What the core says of the message decides whether it may have arrived.
#[test_case(false, "Not sent: " ; "refused")]
#[test_case(true, "may not have arrived" ; "on a connection that broke after it went out")]
fn a_message_that_was_not_sent_is_shown_again(may_be_done: bool, told: &str) {
    let mut screen = Screen::of(world());
    screen.keys("m");
    screen.keys(MESSAGE);
    screen.key(KeyCode::Enter);
    assert!(!screen.text().contains(MESSAGE));
    let (question, asked) = screen.asked(PROMPT_THREAD);
    assert_eq!(asked["text"], MESSAGE);
    let text = REASON.to_owned();
    screen.reply(question, Err(Failed { text, may_be_done }));
    screen.home.pass_a_moment();
    let shown = screen.text();
    assert!(shown.contains(MESSAGE), "{shown}");
    assert!(shown.contains(told), "{shown}");
    assert!(shown.contains("copy the command"), "{shown}");
}

#[test_case(0, 0 => 0 ; "nothing known yet")]
#[test_case(5, 4 => 100 ; "more than thought")]
fn progress_is_never_absurd(bytes: u64, total: u64) -> u64 {
    percent(bytes, total)
}
