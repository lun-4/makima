//! What the screens show and what their keys do, without a daemon.

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use makima_agent::test_util::{HANG_GUARD, poll_until};
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use test_case::test_case;
use ukai_client::ClientError;
use ukai_protocol::{
    Ask, CopyInfo, CopyPlan, EntryInfo, EntryState, Invitation, MachineChoice, Message, ModelInfo,
    NodeInfo, Place, Placement, ProjectInfo, Request, RevocationImpact, Route, ThreadInfo,
    ThreadState, TransferState,
};

use super::compose::{Compose, Field, NO_PROJECT, Wish};
use super::daemon::{Contact, World, telling};
use super::home::{ASKING_MODELS_AGAIN, Answer, DAEMON_LOST, Go, Home, LOOKING, NO_DAEMON};
use super::parts::{Decided, Fate, Revocation, percent};
use super::qr::qr_lines;

const DESK: &str = "desk-id";
const LAPTOP: &str = "laptop-id";
const SHOP: &str = "prj_shop";
const FOLDER: &str = "/work/shop";
const WARNING: &str = "git is missing there";
const QUESTION: &str = "more than 1 GiB";
const OPENS: &str = "Starting the thread";
const SMALL: (u16, u16) = (80, 24);
const BIG: (u16, u16) = (200, 60);

fn node(id: &str, name: &str, this: bool, online: bool) -> NodeInfo {
    NodeInfo {
        id: id.to_owned(),
        name: name.to_owned(),
        online,
        this,
        client_only: false,
    }
}

fn place(machine: &str, path: &str) -> Place {
    Place {
        machine: machine.to_owned(),
        path: path.to_owned(),
    }
}

fn thread(id: &str, title: &str, machine: &str, state: ThreadState) -> ThreadInfo {
    ThreadInfo {
        id: id.to_owned(),
        machine: machine.to_owned(),
        project: Some(SHOP.to_owned()),
        cwd: FOLDER.to_owned(),
        title: title.to_owned(),
        updated_at: 0,
        state,
        attached: 0,
        jobs: 0,
        online: true,
        folder_missing: false,
    }
}

fn world() -> World {
    World {
        contact: Contact::Up,
        nodes: vec![
            node(LAPTOP, "laptop", true, true),
            node(DESK, "desk", false, true),
        ],
        projects: vec![ProjectInfo {
            id: SHOP.to_owned(),
            name: "shop".to_owned(),
            primary: place(DESK, FOLDER),
            copies: vec![CopyInfo {
                place: place(LAPTOP, "/copies/shop"),
                copied_at_ms: 0,
                from: DESK.to_owned(),
                created_by_ukai: true,
            }],
            missing: Vec::new(),
        }],
        threads: vec![
            thread("one", "fix the tests", DESK, ThreadState::Working),
            thread(
                "two",
                "rename things",
                LAPTOP,
                ThreadState::Waiting {
                    on: Ask::Permission,
                },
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
        let (daemon, heard) = telling(world);
        Self {
            home: Home::new(daemon, heard, FOLDER.into()),
        }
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
    let thread = ThreadInfo {
        jobs,
        ..thread("one", "x", DESK, state)
    };
    super::views::state_of(&thread).1
}

#[test_case(ThreadState::Copying { bytes: 1, total: 4 } => "copying 25%")]
#[test_case(ThreadState::Waiting { on: Ask::Question } => "asks a question")]
#[test_case(ThreadState::Resting => "resting")]
#[test_case(ThreadState::Failed { reason: "disk".to_owned() } => "failed: disk")]
fn a_thread_says_how_it_is(state: ThreadState) -> String {
    let mut one = thread("one", "", DESK, state);
    let text = super::views::state_of(&one).1;
    one.online = false;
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

#[test]
fn a_thread_on_an_offline_machine_does_not_open() {
    let mut world = world();
    world.nodes[1].online = false;
    world.threads[0].online = false;
    let mut screen = Screen::of(world);
    assert!(screen.row("fix the tests").contains("offline"));
    screen.key(KeyCode::Enter);
    assert!(screen.text().contains("desk is offline"));
}

#[test_case(Contact::Looking, &[LOOKING] ; "at first")]
#[test_case(
    Contact::None("no ukai daemon runs; start one".to_owned()),
    &[NO_DAEMON, "No ukai daemon runs; start one"] ; "none"
)]
#[test_case(
    Contact::Lost { since: std::time::Instant::now(), reason: "closed".to_owned() },
    &[DAEMON_LOST, "closed", "makima daemon"] ; "lost"
)]
fn without_a_daemon_there_is_one_page(contact: Contact, expected: &[&str]) {
    let mut world = world();
    world.contact = contact;
    let mut screen = Screen::of(world);
    let shown = screen.text();
    for text in expected {
        assert!(shown.contains(text), "{text}: {shown}");
    }
    assert!(!shown.contains("fix the tests"));
    screen.keys("n");
    assert!(screen.text().contains(expected[0]), "no key leads away");
    assert!(matches!(screen.key(KeyCode::Char('q')), Some(Go::Quit)));
}

#[test]
fn a_project_shows_where_it_is_and_what_is_gone() {
    let mut world = world();
    world.projects[0].missing = vec![LAPTOP.to_owned()];
    let coming = TransferState::Copying { bytes: 1, total: 2 };
    world
        .copies
        .insert((SHOP.to_owned(), "tablet-id".to_owned()), coming);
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

#[test]
fn a_revocation_asks_what_happens_to_the_others() {
    let mut screen = Screen::of(world());
    screen.home.take(Answer::Impact {
        node: "stolen".to_owned(),
        decided: Decided::default(),
        impact: RevocationImpact {
            introduced: vec![DESK.to_owned()],
            revoked: vec!["tablet".to_owned()],
        },
    });
    assert!(screen.row("is revoked too").contains("desk"));
    assert!(screen.row("stays out").contains("tablet"));
    screen.keys(" ");
    screen.key(KeyCode::Down);
    screen.keys(" ");
    let shown = screen.text();
    assert!(!shown.contains("is revoked too"), "{shown}");
    assert!(screen.row("comes back").contains("tablet"));
    screen.key(KeyCode::Enter);
    assert!(
        screen.text().contains("comes back"),
        "sent before it was all known"
    );

    // With the desk kept, somebody else turns up. An answer about another choice comes too late.
    let decided = Decided {
        kept: vec![DESK.to_owned()],
        declined: vec!["tablet".to_owned()],
    };
    for (decided, revoked) in [(Decided::default(), "late"), (decided, "camera")] {
        screen.home.take(Answer::Impact {
            node: "stolen".to_owned(),
            decided,
            impact: RevocationImpact {
                introduced: vec![DESK.to_owned()],
                revoked: vec!["tablet".to_owned(), revoked.to_owned()],
            },
        });
    }
    assert!(!screen.text().contains("late"));
    assert!(screen.row("stays out").contains("camera"));
    assert!(screen.row("comes back").contains("tablet"));
    assert!(screen.row("stays ").contains("desk"));
    screen.key(KeyCode::Enter);
    assert!(!screen.text().contains("comes back"));
}

#[test_case(BIG, true ; "big")]
#[test_case(SMALL, false ; "small")]
fn a_device_is_added_with_a_code_or_with_its_text(size: (u16, u16), has_room: bool) {
    const TICKET: &str = "ukai1abc";
    let invitation = Invitation {
        ticket: TICKET.to_owned(),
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
    assert!(shown.contains(&format!("makima daemon enroll {TICKET}")));
    assert!(shown.contains("copy the command"), "{shown}");
}

#[test]
fn a_revocation_without_consequences_only_asks_for_a_yes() {
    let mut screen = Screen::of(world());
    screen.home.take(Answer::Impact {
        node: DESK.to_owned(),
        decided: Decided::default(),
        impact: RevocationImpact {
            introduced: Vec::new(),
            revoked: Vec::new(),
        },
    });
    let asked = screen.text();
    assert!(asked.contains("Revoke this machine?") && !asked.contains("Space"));
}

#[test_case(false, &[], &[] ; "by default")]
#[test_case(true, &["friend"], &["foe"] ; "toggled")]
fn a_revocation_sends_what_was_decided(toggles: bool, kept: &[&str], declined: &[&str]) {
    let fate = |node: &str, was_let_in: bool| Fate {
        node: node.to_owned(),
        name: node.to_owned(),
        was_let_in,
        kept: !was_let_in,
    };
    let fates = vec![fate("friend", true), fate("foe", false)];
    let mut revocation = Revocation::new("stolen".to_owned(), "stolen", fates);
    if toggles {
        for code in [KeyCode::Char(' '), KeyCode::Down, KeyCode::Char(' ')] {
            revocation.handle_key(code.into());
        }
    }
    let Request::RevokeNode {
        keep_nodes,
        decline_revocations,
        ..
    } = revocation.request()
    else {
        panic!("another request");
    };
    assert_eq!(keep_nodes, kept);
    assert_eq!(decline_revocations, declined);
}

#[test]
fn removing_a_copy_names_the_folder_that_goes() {
    let mut screen = Screen::of(world());
    screen.key(KeyCode::Char('2'));
    screen.key(KeyCode::Down);
    screen.key(KeyCode::Down);
    screen.keys("x");
    let asked = screen.text();
    assert!(asked.contains("laptop:/copies/shop"), "{asked}");
    assert!(asked.contains("is deleted"), "{asked}");
}

#[test_case("/work/other", true ; "of nobody")]
#[test_case(FOLDER, true ; "of another machine's project")]
#[test_case("/copies/shop/src", false ; "inside of a copy")]
#[test_case("/", false ; "root")]
fn an_unknown_folder_is_offered(cwd: &str, offered: bool) {
    let (daemon, heard) = telling(world());
    let mut screen = Screen {
        home: Home::new(daemon, heard, cwd.into()),
    };
    assert_eq!(screen.text().contains("is not a project yet"), offered);
}

#[test]
fn a_plugin_shows_what_is_wrong_with_it() {
    let mut world = world();
    world.plugins.entries = vec![EntryInfo {
        path: "group/child".to_owned(),
        package: "mine".to_owned(),
        state: EntryState::Failed,
        released: false,
        diagnostic: Some("line one\nline two".to_owned()),
    }];
    let mut screen = Screen::of(world);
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
    let mut world = world();
    world.plugins.entries = vec![EntryInfo {
        path: "group/child".to_owned(),
        package: "mine".to_owned(),
        state,
        released: false,
        diagnostic: None,
    }];
    let mut screen = Screen::of(world);
    screen.key(KeyCode::Char('4'));
    assert!(screen.row("group/child").contains(expected));
}

fn route(machine: &str, place: Placement) -> Route {
    Route {
        text: String::new(),
        project: Some(SHOP.to_owned()),
        machine: machine.to_owned(),
        machine_chosen: false,
        warning: None,
        machines: vec![MachineChoice {
            machine: machine.to_owned(),
            name: machine.to_owned(),
            place,
        }],
    }
}

fn plan(bytes: u64) -> CopyPlan {
    CopyPlan {
        from: DESK.to_owned(),
        path: "/copies/shop".to_owned(),
        files: 1,
        bytes,
        warnings: vec![WARNING.to_owned()],
        confirm: None,
    }
}

fn typed(form: &mut Compose, text: &str, world: &World) -> Option<Wish> {
    let keys = text.chars();
    let mut wish = None;
    for key in keys {
        let key = KeyEvent::new(KeyCode::Char(key), KeyModifiers::NONE);
        wish = form.handle_key(key, world).or(wish);
    }
    wish
}

fn shown(form: &mut Compose, world: &World) -> String {
    let mut terminal = Terminal::new(TestBackend::new(SMALL.0, SMALL.1)).unwrap();
    terminal
        .draw(|frame| form.draw(frame, frame.area(), world))
        .unwrap();
    crate::components::buffer_text(terminal.backend().buffer())
}

fn press(form: &mut Compose, code: KeyCode, world: &World) -> Option<Wish> {
    form.handle_key(KeyEvent::new(code, KeyModifiers::NONE), world)
}

/// A mention is a choice: it leaves the message once it is whole.
#[test]
fn a_mention_leaves_the_text_and_asks_the_daemon() {
    let world = world();
    let mut form = Compose::new(None);
    let wish = typed(&mut form, "fix @project:shop it", &world);
    let Some(Wish::Route(message)) = wish else {
        panic!("{wish:?}");
    };
    assert_eq!(message.text, "@project:shop");
    form.take_route(route(DESK, Placement::Primary));
    let wish = press(&mut form, KeyCode::Enter, &world);
    let expected = Message {
        text: "fix it".to_owned(),
        project: Some(SHOP.to_owned()),
        machine: None,
        machine_chosen: false,
    };
    assert_eq!(wish, Some(Wish::Start(expected)));
}

/// The daemon was asked already where the message goes.
#[test]
fn nothing_is_pasted_while_a_thread_starts() {
    let world = world();
    let mut form = Compose::new(None);
    typed(&mut form, "go", &world);
    let wish = press(&mut form, KeyCode::Enter, &world);
    assert!(matches!(wish, Some(Wish::Start(_))));
    assert_eq!(form.paste("later @project:shop ", &world), None);
    assert!(!shown(&mut form, &world).contains("later"));
}

#[test]
fn a_mention_can_be_picked_while_it_is_typed() {
    let world = world();
    let mut form = Compose::new(None);
    assert_eq!(typed(&mut form, "go @des", &world), None);
    assert!(shown(&mut form, &world).contains("@node:desk"));
    let wish = press(&mut form, KeyCode::Tab, &world);
    assert!(matches!(wish, Some(Wish::Route(message)) if message.text == "@node:desk"));
    assert!(!shown(&mut form, &world).contains("@des"));
}

#[test_case(Placement::Primary, None => "desk · primary")]
#[test_case(Placement::HasCopy, None => "desk · has copy")]
#[test_case(Placement::WillCopy, Some(3 << 20) => "desk · will copy · 3.0 MiB")]
#[test_case(Placement::Offline, None => "desk · offline")]
#[test_case(Placement::Scratch, None => "desk ▾")]
fn the_machine_says_what_it_takes_to_run_there(place: Placement, size: Option<u64>) -> String {
    let world = world();
    let mut form = Compose::new(Some(SHOP.to_owned()));
    form.take_route(route(DESK, place));
    assert_eq!(form.needs_copy().is_some(), size.is_some());
    if let Some(size) = size {
        form.take_plan(SHOP.to_owned(), DESK.to_owned(), Ok(plan(size)));
    }
    let shown = shown(&mut form, &world);
    let from = shown.find("desk").unwrap();
    let text = shown[from..].split("  ").next().unwrap();
    text.strip_suffix(" ▾")
        .filter(|text| *text != "desk")
        .unwrap_or(text)
        .trim()
        .to_owned()
}

#[test]
fn every_machine_without_a_copy_says_how_big_it_would_be() {
    let mut screen = Screen::of(world());
    screen.keys("n");
    let mut route = route(LAPTOP, Placement::Primary);
    route
        .machines
        .extend([DESK, "tablet"].map(|machine| MachineChoice {
            machine: machine.to_owned(),
            name: machine.to_owned(),
            place: Placement::WillCopy,
        }));
    screen.home.take(Answer::Routed {
        asked: 1,
        route: Ok(route),
        starts: false,
    });
    screen.key(KeyCode::BackTab);
    screen.key(KeyCode::BackTab);
    screen.key(KeyCode::Enter);
    assert_eq!(screen.text().matches("will copy").count(), 2);
    screen.home.take(Answer::Planned {
        project: SHOP.to_owned(),
        machine: DESK.to_owned(),
        plan: Ok(plan(3 << 20)),
    });
    let shown = screen.text();
    assert_eq!(shown.matches("will copy · 3.0 MiB").count(), 2, "{shown}");
    assert!(!shown.contains(WARNING), "the primary needs no copy");
}

#[test]
fn a_copy_that_needs_no_yes_still_shows_its_warnings() {
    let mut form = Compose::new(Some(SHOP.to_owned()));
    form.take_route(route(DESK, Placement::WillCopy));
    form.take_plan(SHOP.to_owned(), DESK.to_owned(), Ok(plan(1)));
    assert!(shown(&mut form, &world()).contains(WARNING));

    let mut screen = Screen::of(world());
    screen.home.take(Answer::Copy {
        project: SHOP.to_owned(),
        to: LAPTOP.to_owned(),
        plan: Ok(plan(1)),
    });
    assert!(screen.text().contains(WARNING));
}

/// The next key would answer a question that the user has not even seen.
#[test_case("m" ; "in a prompt")]
#[test_case("n" ; "in a form")]
fn a_late_question_waits_until_the_user_is_done_typing(opens: &str) {
    let mut screen = Screen::of(world());
    screen.keys(opens);
    screen.keys("hell");
    screen.home.take(Answer::Copy {
        project: SHOP.to_owned(),
        to: LAPTOP.to_owned(),
        plan: Ok(CopyPlan {
            confirm: Some(QUESTION.to_owned()),
            ..plan(1)
        }),
    });
    screen.keys("y");
    let shown = screen.text();
    assert!(
        shown.contains("helly") && !shown.contains(QUESTION),
        "{shown}"
    );
    screen.key(KeyCode::Esc);
    screen.home.catch_up();
    assert!(screen.text().contains(QUESTION));
}

fn started(form: u64) -> Answer {
    Answer::Started {
        form,
        thread: "new".to_owned(),
    }
}

fn not_started(form: u64) -> Answer {
    Answer::NotStarted {
        form,
        thread: Box::default(),
        error: ClientError::Closed,
    }
}

#[test_case(started, "started" ; "it started")]
#[test_case(not_started, "did not start" ; "it failed")]
fn a_start_that_the_user_left_does_not_touch_the_next_form(answer: fn(u64) -> Answer, told: &str) {
    let mut screen = Screen::of(world());
    screen.keys("nfirst");
    screen.key(KeyCode::Enter);
    screen.key(KeyCode::Esc);
    screen.keys("nsecond");
    screen.home.take(answer(1));
    let shown = screen.text();
    assert!(shown.contains("second") && shown.contains(told), "{shown}");
    assert!(!shown.contains(OPENS) && !shown.contains('✖'), "{shown}");

    screen.home.take(not_started(2));
    assert!(screen.text().contains('✖'));
    screen.home.take(started(2));
    assert!(screen.text().contains(OPENS));
}

/// There is no daemon behind the screen, so nothing arrives.
#[test]
fn a_message_that_was_not_sent_is_shown_again() {
    let mut screen = Screen::of(world());
    screen.keys("mhello there");
    screen.key(KeyCode::Enter);
    assert!(!screen.text().contains("hello there"));
    let shown = poll_until(HANG_GUARD, || {
        screen.home.catch_up();
        Some(screen.text()).filter(|shown| shown.contains("hello there"))
    });
    let shown = smol::block_on(shown).expect("the text came back");
    assert!(shown.contains("may not have arrived"), "{shown}");
    assert!(shown.contains("copy the command"), "{shown}");
}

#[test]
fn the_models_are_asked_for_again_with_a_key() {
    let mut screen = Screen::of(world());
    screen.keys("n");
    screen.key(KeyCode::BackTab);
    screen.key(KeyCode::Enter);
    let shown = screen.text();
    assert!(shown.contains("Ctrl+R refresh"), "{shown}");
    assert!(!shown.contains(ASKING_MODELS_AGAIN));
    let refresh = KeyEvent::new(KeyCode::Char('r'), KeyModifiers::CONTROL);
    screen.home.handle(Event::Key(refresh));
    let shown = screen.text();
    assert!(shown.contains(ASKING_MODELS_AGAIN) && shown.contains("Ctrl+R refresh"));
}

/// A machine may take seconds to tell its models.
#[test]
fn models_that_come_late_meet_what_was_typed() {
    let answer = |machine: Option<&str>| Answer::Models {
        machine: machine.map(str::to_owned),
        models: ["mock/fast", "mock/slow"]
            .map(|id| ModelInfo {
                id: id.to_owned(),
                provider: "mock".to_owned(),
            })
            .into(),
    };
    let mut screen = Screen::of(world());
    screen.keys("n");
    screen.key(KeyCode::BackTab);
    screen.key(KeyCode::Enter);
    screen.keys("slow");
    screen.home.take(answer(Some(DESK)));
    assert!(!screen.text().contains("mock/"), "of another machine");
    screen.home.take(answer(None));
    let text = screen.text();
    assert!(
        text.contains("mock/slow") && !text.contains("mock/fast"),
        "{text}"
    );
    screen.key(KeyCode::Enter);
    assert!(screen.row("Model").contains("mock/slow"));

    screen.home.take(answer(None));
    assert!(!screen.text().contains("mock/fast"), "nobody asks any more");
}

/// Another project goes back to its primary, unless the user chose a machine.
#[test]
fn a_chosen_machine_outlives_another_project() {
    let mut form = Compose::new(None);
    let asked = form.choose(Field::Project, Some(SHOP.to_owned())).unwrap();
    assert!(!asked.machine_chosen);
    let mut chosen = route(LAPTOP, Placement::HasCopy);
    chosen.machine_chosen = true;
    let asked = form
        .choose(Field::Machine, Some(LAPTOP.to_owned()))
        .unwrap();
    assert_eq!(asked.machine.as_deref(), Some(LAPTOP));
    form.take_route(chosen);
    let asked = form.choose(Field::Project, None).unwrap();
    assert!(asked.machine_chosen && asked.project.is_none());
}

#[test]
fn a_model_does_not_follow_to_another_machine() {
    let mut form = Compose::new(None);
    form.take_route(route(DESK, Placement::Scratch));
    form.choose(Field::Model, Some("mock/slow".to_owned()));
    form.take_route(route(DESK, Placement::Scratch));
    assert_eq!(form.model.as_deref(), Some("mock/slow"));
    form.take_route(route(LAPTOP, Placement::Scratch));
    assert_eq!(form.model, None);
}

#[test]
fn a_form_starts_on_the_project_of_the_folder() {
    let (daemon, heard) = telling(world());
    let mut screen = Screen {
        home: Home::new(daemon, heard, "/copies/shop/src".into()),
    };
    screen.keys("n");
    let shown = screen.text();
    assert!(
        shown.contains("shop ▾") && !shown.contains(NO_PROJECT),
        "{shown}"
    );
}

#[test_case(0, 0 => 0 ; "nothing known yet")]
#[test_case(5, 4 => 100 ; "more than thought")]
fn progress_is_never_absurd(bytes: u64, total: u64) -> u64 {
    percent(bytes, total)
}
