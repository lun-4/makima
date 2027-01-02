//! The web client in a real browser: on loopback, and as a phone behind a relay.

use std::io::{BufReader as IoReader, Write as _};
use std::net::TcpStream;

use makima_protocol::method::BAR;
use qrcode::{Color, EcLevel, QrCode};
use ukai_daemon::{
    CONTENT_POLICY, REVOKED, Relay, SERVER, UNKNOWN_LOGIN, WRONG_HOST, WRONG_ORIGIN,
};
use ukai_protocol::{BrowserLogin, REVOKED_THREADS_GO_ON, login_of};

use super::super::browser::{Browser, Page, Screen};
use test_case::test_case;

use super::waiting::{self, Screen as Client};
use super::*;

const NOT_CONNECTED: &str = "Not connected for";
/// What a browser keeps to be let in.
const TOKEN_OF_PAGE: &str = "JSON.parse(localStorage['ukai.core']).token";
const LOGGED_IN: &str = "No threads yet";
const NOT_LOGGED_IN: &str = "not logged in";
const NO_DAEMON: &str = "No connection to your daemon";
/// Of the notice of a browser that forgot its token without its daemon.
const STILL_LET_IN: &str = "still lets this browser in";
const WORKING: &str = "Working";
const SWITCHED: &[u8] = b"HTTP/1.1 101";
const ALLOW: &str =
    "[...document.querySelectorAll('.ask button')].find((it) => it.innerText === 'Allow')";
/// A red pixel.
pub(super) const PICTURE: &[u8] = &[
    0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00, 0x0d, 0x49, 0x48, 0x44, 0x52,
    0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x08, 0x02, 0x00, 0x00, 0x00, 0x90, 0x77, 0x53,
    0xde, 0x00, 0x00, 0x00, 0x0c, 0x49, 0x44, 0x41, 0x54, 0x08, 0xd7, 0x63, 0xf8, 0xcf, 0xc0, 0x00,
    0x00, 0x03, 0x01, 0x01, 0x00, 0x18, 0xdd, 0x8d, 0xb0, 0x00, 0x00, 0x00, 0x00, 0x49, 0x45, 0x4e,
    0x44, 0xae, 0x42, 0x60, 0x82,
];

impl Machine {
    /// A page that logged in with the address the daemon gave.
    fn browse(&mut self, browser: &Browser, screen: Screen) -> Page {
        let address: String = self.ask(&Request::LogInBrowser {});
        let page = browser.open(&address, screen);
        page.wait_for_text("Threads");
        page
    }

    fn web(&self) -> String {
        format!("127.0.0.1:{}", self.home.place.2)
    }
}

/// Nothing broke, and nothing was blocked that the page needs.
fn assert_quiet(page: &Page) {
    assert_eq!(page.complaints(), Vec::<String>::new());
}

/// Threads that rest, by their titles.
fn start_threads(desk: &mut Machine, titles: &[&str]) {
    for title in titles {
        let new = New {
            prompt: Some((*title).to_owned()),
            ..on(&desk.node)
        };
        let thread = desk.start(new).unwrap().thread;
        desk.home.provider.next_turn().finish(ANSWER);
        desk.host.wait_idle(&thread);
    }
}

/// Allow stays disabled only for a moment, which a poll can miss on a loaded machine.
fn latch_allow_disabled(page: &Page) {
    page.eval(&format!(
        "new MutationObserver((_, observer) => {{
            if (document.querySelector('[role=dialog]') || {ALLOW}?.matches(':disabled') !== true) return;
            observer.disconnect();
            window.wasDisabled = true;
        }}).observe(document.body, {{ attributes: true, attributeFilter: ['disabled'], childList: true, subtree: true }})"
    ));
}

fn send(page: &Page, text: &str) {
    page.click("Message");
    page.write(text);
    page.click("Send");
}

/// Lists the threads of two machines, starts one on the other, and answers what it asks.
#[test]
fn web_client() {
    let (mut desk, mut laptop) = pair();
    let project = desk.add_project("app");
    let browser = Browser::start();
    let page = laptop.browse(&browser, Screen::Desktop);
    assert_eq!(
        page.eval("location.href"),
        format!("http://{}/", laptop.web())
    );
    assert_eq!(page.eval("history.length <= 2"), true);

    page.click("New");
    page.wait_for_text("No project");
    page.click("Message");
    page.write("@project:app ");
    page.wait_for_text("primary");
    page.write(PROMPT);
    page.picture("new-desktop");
    page.click("Start");
    let turn = desk.home.provider.next_turn();
    assert!(!turn.request.contains("@project"));
    page.wait_for_text("app on ");
    // Where a thread works is chosen once, before it starts.
    let choices = "[...document.querySelectorAll('button')].filter((it) => /^(Project|Machine)\\b/.test(it.innerText.trim())).length";
    assert_eq!(page.eval(choices), 0);
    turn.call("bash", &json!({ "command": "echo printed there" }));
    page.wait_for_text("echo printed there");
    page.picture("permission-desktop");
    page.click("Allow");
    let turn = desk.home.provider.next_turn();
    page.wait_for_text("printed there");
    turn.call("question", &a_question());
    page.wait_for_text(QUESTION_TEXT);
    page.picture("question-desktop");
    page.click("○ right");
    let turn = desk.home.provider.next_turn();
    assert!(turn.request.contains("right"));
    let id = laptop.threads()[0].id.clone();
    assert_eq!(laptop.threads()[0].project.as_ref(), Some(&project.id));

    // Somebody else is faster.
    turn.call("bash", &json!({ "command": "true" }));
    page.wait_for_text("Permission");
    let mut near = desk.follow(&desk.node, &id, "desk");
    let (asked, params) = near.wait_method(PERMISSION);
    near.thread.answer(asked.unwrap(), &allow(&params)).unwrap();
    page.wait_for_text("answered on desk");

    let turn = desk.home.provider.next_turn();
    let picture = laptop.home.place.0.join("pixel.png");
    fs::write(&picture, PICTURE).unwrap();
    page.attach(&picture);
    page.wait_for_text("This model takes no images");
    page.wait_for_text(WORKING);
    send(&page, "one more thing");
    turn.finish(ANSWER);
    page.wait_for_text(ANSWER);
    let turn = desk.home.provider.next_turn();
    assert!(turn.request.contains("one more thing"));
    page.click("Stop the turn");
    page.wait_until_gone(WORKING);
    desk.host.wait_idle(&id);
    // Too late, and nobody hears it.
    turn.finish("said after the end");
    send(&page, "go on");
    let turn = desk.home.provider.next_turn();
    assert!(turn.request.contains("go on") && !turn.request.contains("said after the end"));
    turn.finish("the end");
    page.wait_for_text("the end");
    assert!(!page.text().contains("said after the end"));
    assert_quiet(&page);
    drop(browser);
    desk.stop();
    laptop.stop();
}

/// Enter comes right after the picture, and then the user may be off to another thread.
#[test_case(false ; "and the user stays")]
#[test_case(true ; "and the user goes")]
fn a_message_waits_for_its_picture(leaves: bool) {
    const SLOW_FILES: &str = "void (window.read = [], File.prototype.arrayBuffer = function () {
        return new Promise((done) => read.push(() => new Response(this).arrayBuffer().then(done)));
    })";
    let mut desk = Machine::new();
    let providers = desk.home.place.config().join("providers.toml");
    let config = fs::read_to_string(&providers).unwrap();
    fs::write(providers, format!("{config}supports_vision = true\n")).unwrap();
    start_threads(&mut desk, &["alpha", "beta"]);
    let browser = Browser::start();
    let page = desk.browse(&browser, Screen::Desktop);
    page.eval(SLOW_FILES);
    page.click("beta");
    page.wait_until("document.querySelector('.composer') !== null");
    page.wait_for_text(ANSWER);
    let picture = desk.home.place.0.join("pixel.png");
    fs::write(&picture, PICTURE).unwrap();
    page.attach(&picture);
    page.wait_for_text("Reading an image");
    page.click("Message");
    page.write("look at it");
    page.press("Enter");
    page.wait_for_text("goes out after that");
    if leaves {
        page.click("alpha");
        page.wait_until_gone("goes out after that");
    }
    page.eval("void read.forEach((it) => it())");
    let turn = desk.home.provider.next_turn();
    assert!(turn.request.contains("look at it"), "{}", turn.request);
    assert!(turn.request.contains("data:image/png;base64,"));
    if !leaves {
        page.wait_until("document.querySelector('.composer textarea').value === ''");
        page.wait_until("document.querySelector('.composer .pictures') === null");
    }
    turn.finish("seen");
    assert_quiet(&page);
    drop(browser);
    desk.stop();
}

/// Each tab saves all drafts of the browser at once, and hears what the other one saved.
#[test]
fn two_tabs_keep_the_drafts_of_both() {
    const FIRST: &str = "half a thought";
    const SECOND: &str = "another one";
    let has = |text: &str| {
        let text = json!(text);
        format!("document.querySelector('.composer textarea')?.value === {text}")
    };
    let mut desk = Machine::new();
    start_threads(&mut desk, &["alpha", "beta"]);
    let browser = Browser::start();
    let page = desk.browse(&browser, Screen::Desktop);
    let other = browser.open(&format!("http://{}/", desk.web()), Screen::Desktop);
    for (tab, title, text) in [(&page, "alpha", FIRST), (&other, "beta", SECOND)] {
        tab.wait_for_text(title);
        tab.click(title);
        tab.wait_until(&format!(
            "document.title === {}",
            json!(format!("ukai - {title}"))
        ));
        tab.wait_until("document.querySelector('.composer') !== null");
        tab.click("Message");
        tab.write(text);
    }
    let both = json!([FIRST, SECOND]);
    let are_saved =
        format!("{both}.every((it) => localStorage['ukai.drafts']?.includes(it) ?? false)");
    page.wait_until(&are_saved);
    page.reload();
    page.wait_until(&has(FIRST));
    page.click("beta");
    page.wait_until(&has(SECOND));

    // Both have the same thread on screen now, and what is sent in one is no draft in the other.
    page.click("Send");
    let turn = desk.home.provider.next_turn();
    assert!(turn.request.contains(SECOND));
    other.wait_until(&has(""));
    turn.finish(ANSWER);
    other.click("alpha");
    other.wait_until(&has(FIRST));
    for tab in [&page, &other] {
        assert_quiet(tab);
    }
    drop(browser);
    desk.stop();
}

/// The draft comes a moment after the field, on a slow device a long one.
#[test]
fn what_is_typed_while_a_thread_opens_is_not_lost() {
    let mut desk = Machine::new();
    start_threads(&mut desk, &[PROMPT]);
    let browser = Browser::start();
    let page = desk.browse(&browser, Screen::Phone);
    page.eval(
        "new MutationObserver((_, observer) => {
            const field = document.querySelector('.composer textarea');
            if (!field) return;
            observer.disconnect();
            window.tookKeys = !field.disabled;
            field.focus();
            document.execCommand('insertText', false, 'early');
        }).observe(document.body, { childList: true, subtree: true })",
    );
    page.click(PROMPT);
    page.wait_for_text(ANSWER);
    page.wait_until("document.querySelector('.composer textarea')?.disabled === false");
    let kept = "document.querySelector('.composer textarea').value === 'early'";
    assert_eq!(page.eval("window.tookKeys"), page.eval(kept));
    assert_quiet(&page);
    drop(browser);
    desk.stop();
}

/// The arrows go through the rows on screen first, and then to earlier messages.
#[test]
fn a_long_message_is_gone_through_row_by_row() {
    const TITLE: &str = "alpha";
    const EARLIER: &str = "look around";
    const MOST_ROWS: usize = 20;
    let long = "word ".repeat(120);
    let is = |text: &str, and: &str| {
        let text = json!(text);
        format!(
            "((it) => it.value === {text} && {and})(document.querySelector('.composer textarea'))"
        )
    };
    let mut desk = Machine::new();
    start_threads(&mut desk, &[TITLE]);
    let browser = Browser::start();
    let page = desk.browse(&browser, Screen::Desktop);
    page.click(TITLE);
    page.wait_until("document.querySelector('.composer') !== null");
    page.wait_for_text(ANSWER);
    send(&page, EARLIER);
    desk.home.provider.next_turn().finish(ANSWER);
    page.wait_until("document.querySelector('.composer textarea').value === ''");
    page.click("Message");
    page.write(&long);
    page.press("ArrowUp");
    page.wait_until(&is(&long, "it.selectionStart < it.value.length"));
    for _ in 0..MOST_ROWS {
        page.press("ArrowUp");
    }
    page.wait_until(&is(EARLIER, "true"));
    page.press("ArrowDown");
    let is_at_end = is(&long, "it.selectionStart === it.value.length");
    page.wait_until(&is_at_end);
    page.press("ArrowUp");
    page.wait_until(&is(&long, "it.selectionStart < it.value.length"));
    page.press("ArrowDown");
    page.wait_until(&is_at_end);
    assert_quiet(&page);
    drop(browser);
    desk.stop();
}

/// The page has no file for a picture that came out of the queue.
#[test]
fn a_picture_that_comes_back_is_shown() {
    const LOOK: &str = "look at it";
    const SHOWN: &str = "document.querySelector('.composer .pictures img')?.naturalWidth === 1";
    let mut desk = Machine::new();
    desk.home.let_it_see();
    let new = New {
        prompt: Some(PROMPT.to_owned()),
        ..New::default()
    };
    desk.start(new).unwrap();
    let turn = desk.home.provider.next_turn();
    let browser = Browser::start();
    let page = desk.browse(&browser, Screen::Desktop);
    page.click(PROMPT);
    page.wait_until("document.querySelector('.composer') !== null");
    page.wait_for_text(WORKING);
    let picture = desk.home.place.0.join("pixel.png");
    fs::write(&picture, PICTURE).unwrap();
    page.attach(&picture);
    page.wait_until(SHOWN);
    send(&page, LOOK);
    page.wait_until("document.querySelector('.queue li') !== null");
    page.wait_until("document.querySelector('.composer .pictures') === null");
    page.click(&format!("Edit: {LOOK}"));
    page.wait_until(SHOWN);
    page.click("Send");
    page.wait_until("document.querySelector('.queue li') !== null");
    turn.finish(ANSWER);
    let turn = desk.home.provider.next_turn();
    assert!(turn.request.contains(LOOK));
    assert!(turn.request.contains("data:image/png;base64,iVBOR"));
    turn.finish(ANSWER);
    assert_quiet(&page);
    drop(browser);
    desk.stop();
}

/// Neither leaves the user in front of a page that says nothing.
#[test]
fn a_refused_login_is_tried_again_and_a_failed_turn_says_why() {
    let mut desk = Machine::new();
    desk.home.provider.refuse_next(401);
    let new = New {
        prompt: Some(PROMPT.to_owned()),
        ..New::default()
    };
    desk.start(new).unwrap();
    let browser = Browser::start();
    let page = desk.browse(&browser, Screen::Desktop);
    page.click(PROMPT);
    page.wait_for_text("refused the login");
    page.click("Try again");
    desk.home.provider.next_turn().finish(ANSWER);
    page.wait_for_text(ANSWER);

    desk.home.provider.refuse_next(400);
    send(&page, "one more");
    let shown = format!(
        "document.querySelector('.conversation [role=alert]')?.innerText.includes({}) ?? false",
        json!(REFUSED)
    );
    page.wait_until(&shown);
    send(&page, "and now?");
    let turn = desk.home.provider.next_turn();
    assert!(turn.request.contains("and now?"));
    page.wait_until(&format!("!({shown})"));
    turn.finish("back from holiday");
    page.wait_for_text("back from holiday");
    assert_quiet(&page);
    drop(browser);
    desk.stop();
}

/// One view of the page shows whatever the core has open.
#[test]
fn a_dialog_of_the_core_is_used_in_the_page() {
    let mut desk = Machine::new();
    desk.home.set_init(YOLO);
    start_threads(&mut desk, &[PROMPT]);
    let browser = Browser::start();
    let page = desk.browse(&browser, Screen::Phone);
    page.click(PROMPT);
    page.wait_for_text(ANSWER);

    send(&page, "/btw why is that?");
    let question = desk.home.provider.next_turn();
    assert!(question.request.contains("why is that?"));
    question.finish("because of the milk");
    page.wait_for_text("because of the milk");
    page.press("Escape");
    page.wait_until_gone("because of the milk");
    send(&page, "!echo $((40 + 2)) apples");
    page.wait_for_text("42 apples");

    page.click("Go back");
    page.wait_for_text("Go back to an earlier prompt");
    page.wait_until("!!document.querySelector('[role=dialog] .option')");
    page.eval("document.querySelector('[role=dialog] .option').click()");
    page.wait_until_gone(ANSWER);
    let field = format!(
        "document.querySelector('[aria-label=Message]').value === {}",
        json!(PROMPT)
    );
    page.wait_until(&field);
    assert_quiet(&page);
    drop(browser);
    desk.stop();
}

/// The rest of the sentence would be typed at its buttons, and the keys of a window as well.
#[test]
fn a_plan_that_comes_up_takes_no_focus_from_what_is_written() {
    const FIELD: &str = "document.querySelector('[aria-label=Message]')";
    const PAUSE: &str = "Pause, and you can decide";
    let mut desk = Machine::new();
    desk.home.set_init(YOLO);
    start_threads(&mut desk, &[PROMPT]);
    let browser = Browser::start();
    let page = desk.browse(&browser, Screen::Desktop);
    page.click(PROMPT);
    page.wait_for_text(ANSWER);
    page.click("[BUILD]");
    page.click("[PLAN]");
    page.wait_until("document.querySelector('[role=dialog]') === null");
    page.wait_for_text("[PLAN]");
    send(&page, "think first");
    let turn = desk.home.provider.next_turn();
    let path = plan_path(&turn.request).to_owned();
    let write = json!({ "path": path, "content": "# First the tests" });
    turn.call("write", &write);
    let turn = desk.home.provider.next_turn();

    page.eval(&format!("{FIELD}.focus()"));
    page.write("half a");
    turn.finish("it is written");
    page.wait_for_text(PAUSE);
    page.write(" message");
    let is_whole = format!("{FIELD}.value === 'half a message'");
    page.wait_until(&is_whole);
    page.wait_until("document.activeElement.matches('[role=dialog] .option')");
    assert_eq!(page.eval(&is_whole), true);
    page.click("Refine the plan");
    page.wait_until(&format!("document.activeElement === {FIELD}"));

    page.press("Enter");
    let turn = desk.home.provider.next_turn();
    assert!(turn.request.contains("half a message"));
    send(&page, "/btw why is that?");
    desk.home.provider.next_turn().finish("because of the milk");
    page.wait_for_text("because of the milk");
    turn.finish("it is written again");
    page.wait_for_text(PAUSE);
    assert_eq!(
        page.eval("document.activeElement.closest('.window') !== null"),
        true
    );
    page.press("Escape");
    page.wait_until("document.activeElement.matches('[role=dialog] .option')");
    page.wait_for_text("First the tests");
    assert_quiet(&page);
    drop(browser);
    desk.stop();
}

/// `/btw` is a plugin, and its window follows the answer until the user scrolls.
#[test]
fn a_plugin_answers_in_its_window_during_a_turn() {
    const GRID: &str = "document.querySelector('.window .grid')";
    const BESIDE: &str = "(() => {
        const room = document.querySelector('.window-room');
        room.dispatchEvent(new PointerEvent('pointerdown', { bubbles: true }));
        room.click();
    })()";
    let rows = |from: u32| -> String {
        let rows = (from..from + 60).map(|row| format!("- item {row}\n"));
        rows.collect()
    };
    let mut desk = Machine::new();
    desk.home.let_it_see();
    let new = New {
        prompt: Some(PROMPT.to_owned()),
        ..New::default()
    };
    desk.start(new).unwrap();
    let turn = desk.home.provider.next_turn();
    let browser = Browser::start();
    let page = desk.browse(&browser, Screen::Desktop);
    page.click(PROMPT);
    page.wait_for_text(WORKING);

    let picture = desk.home.place.0.join("pixel.png");
    fs::write(&picture, PICTURE).unwrap();
    page.attach(&picture);
    page.wait_until("document.querySelector('.composer img') !== null");
    send(&page, "/btw why is that?");
    let question = desk.home.provider.next_turn();
    assert!(question.request.contains("why is that?") && question.request.contains(PROMPT));
    assert!(question.request.contains("data:image/png;base64,iVBOR"));
    page.wait_for_text("Q: why is that?");
    question.say(&rows(1));
    page.wait_for_text("item 60");
    let is_at_the_end = format!(
        "{GRID}.scrollTop > 0 && {GRID}.scrollTop + {GRID}.clientHeight >= {GRID}.scrollHeight - 2"
    );
    page.wait_until(&is_at_the_end);
    page.picture("plugin-window-desktop");

    // The browser tells of it with the next frame.
    let scroll = format!(
        "new Promise((done) => {{
            {GRID}.scrollTop = Math.round({GRID}.scrollTop / 2);
            requestAnimationFrame(() => requestAnimationFrame(() => done({GRID}.scrollTop)));
        }})"
    );
    let scrolled = page.eval(&scroll);
    // The plugin goes on from there, so it knows of it.
    page.press("ArrowUp");
    page.wait_until(&format!("{GRID}.scrollTop < {scrolled}"));
    let place = page.eval(&format!("{GRID}.scrollTop"));
    question.say(&rows(61));
    page.wait_for_text("item 120");
    question.say("- the last one\n");
    page.wait_for_text("the last one");
    assert_eq!(page.eval(&format!("{GRID}.scrollTop")), place);
    page.press("Escape");
    page.wait_until(&format!("{GRID} === null"));
    question.assert_cut_off();

    send(&page, "/btw and now?");
    let question = desk.home.provider.next_turn();
    page.wait_for_text("Q: and now?");
    page.eval(BESIDE);
    page.wait_until(&format!("{GRID} === null"));
    question.assert_cut_off();

    turn.finish(ANSWER);
    page.wait_for_text(ANSWER);
    assert!(!page.text().contains("why is that?"));
    assert_quiet(&page);
    drop(browser);
    desk.stop();
}

/// A click that was meant for what was there a moment before allows nothing.
#[test]
fn what_comes_up_under_the_mouse_is_not_answered() {
    let mut desk = Machine::new();
    desk.home.set_init(PLUGIN);
    start_threads(&mut desk, &[PROMPT]);
    let browser = Browser::start();
    let page = desk.browse(&browser, Screen::Phone);
    page.click(PROMPT);
    page.wait_for_text(ANSWER);

    // Enter chooses what has the focus, and not what the arrow keys were at.
    send(&page, "/menu");
    page.wait_until("document.activeElement?.getAttribute('aria-label') === 'Filter'");
    page.press("ArrowDown");
    page.eval("document.querySelectorAll('[role=dialog] .option')[0].focus()");
    assert_eq!(
        page.eval("document.activeElement.innerText.includes('Ask before')"),
        true
    );
    page.press("Enter");
    page.wait_until_gone("Ask before a tool runs");

    page.eval(&format!(
        "new MutationObserver(() => {{
            const allow = {ALLOW};
            if (allow && window.wasEarly === undefined) {{
                window.wasEarly = allow.matches(':disabled');
                allow.click();
            }}
        }}).observe(document.body, {{ childList: true, subtree: true }})"
    ));
    send(&page, "go on");
    let turn = desk.home.provider.next_turn();
    turn.call("bash", &json!({ "command": "echo it ran" }));
    page.wait_until("window.wasEarly !== undefined");
    assert_eq!(page.eval("window.wasEarly"), true);
    page.click("Allow");
    desk.home.provider.next_turn().finish("done");
    page.wait_for_text("done");
    assert_quiet(&page);
    drop(browser);
    desk.stop();
}

/// A tap that was meant for a menu of the page answers nothing that was below it.
#[test]
fn an_answer_right_after_a_menu_closes_does_not_count() {
    let takes = format!("{ALLOW}?.matches(':disabled') === false");
    let mut desk = Machine::new();
    desk.home.set_init(PLUGIN);
    start_threads(&mut desk, &[PROMPT]);
    let browser = Browser::start();
    let page = desk.browse(&browser, Screen::Desktop);
    page.click(PROMPT);
    page.wait_for_text(ANSWER);
    send(&page, "/menu");
    page.click("Ask before a tool runs");
    page.wait_until_gone("Ask before a tool runs");
    send(&page, "go on");
    let turn = desk.home.provider.next_turn();
    turn.call("bash", &json!({ "command": "echo it ran" }));
    page.wait_until(&takes);

    page.click("Keys");
    page.wait_for_text("Says so");
    page.eval(&format!(
        "new MutationObserver((_, observer) => {{
            if (document.querySelector('[role=dialog]')) return;
            observer.disconnect();
            {ALLOW}.click();
        }}).observe(document.body, {{ childList: true, subtree: true }})"
    ));
    latch_allow_disabled(&page);
    page.press("Escape");
    page.wait_until("window.wasDisabled === true");
    page.wait_until(&takes);
    page.click("Allow");
    desk.home.provider.next_turn().finish("done");
    page.wait_for_text("done");
    assert_quiet(&page);
    drop(browser);
    desk.stop();
}

/// What came up behind the browser's file chooser is not answered by a click right after it closes.
#[test]
fn an_answer_right_after_a_file_is_chosen_does_not_count() {
    let takes = format!("{ALLOW}?.matches(':disabled') === false");
    let mut desk = Machine::new();
    let providers = desk.home.place.config().join("providers.toml");
    let config = fs::read_to_string(&providers).unwrap();
    fs::write(providers, format!("{config}supports_vision = true\n")).unwrap();
    desk.home.set_init(PLUGIN);
    start_threads(&mut desk, &[PROMPT]);
    let browser = Browser::start();
    let page = desk.browse(&browser, Screen::Desktop);
    page.intercept_file_chooser();
    page.click(PROMPT);
    page.wait_for_text(ANSWER);
    send(&page, "/menu");
    page.click("Ask before a tool runs");
    page.wait_until_gone("Ask before a tool runs");
    send(&page, "go on");
    let turn = desk.home.provider.next_turn();

    page.click("Attach an image");
    turn.call("bash", &json!({ "command": "echo it ran" }));
    page.wait_until(&takes);
    page.eval(&format!(
        "void addEventListener('change', () => {{ {ALLOW}.click(); }}, {{ once: true }})"
    ));
    let picture = desk.home.place.0.join("pixel.png");
    fs::write(&picture, PICTURE).unwrap();
    latch_allow_disabled(&page);
    page.attach(&picture);
    page.wait_until("window.wasDisabled === true");
    page.wait_until(&takes);
    page.click("Allow");
    desk.home.provider.next_turn().finish("done");
    page.wait_for_text("done");
    assert_quiet(&page);
    drop(browser);
    desk.stop();
}

/// A plugin's panel, such as the one with the todos, stands above the field and takes nothing from the
/// conversation.
#[test]
fn a_panel_stands_above_the_field() {
    const PANEL: &str = r#"
local panel
makima.api.register_command({
  name = "panel", tui_only = true, description = "Opens a panel",
  handler = function()
    local buf = makima.ui.buf()
    buf:line({ { "a row of the panel" } })
    panel = makima.ui.open_win(buf, { split = "panel", height = 3, title = " Panel ", focus = false })
  end,
})
"#;
    let mut desk = Machine::new();
    desk.home.set_init(PANEL);
    start_threads(&mut desk, &[PROMPT]);
    let browser = Browser::start();
    let page = desk.browse(&browser, Screen::Desktop);
    page.click(PROMPT);
    page.wait_for_text(ANSWER);
    send(&page, "/panel");
    page.wait_for_text("a row of the panel");
    let is_above_the_field = "document.querySelector('.panels + .composer') !== null \
        && document.querySelector('[role=dialog]') === null";
    assert_eq!(page.eval(is_above_the_field), true);
    send(&page, "go on");
    desk.home.provider.next_turn().finish("done");
    page.wait_for_text("done");
    assert_eq!(page.eval(is_above_the_field), true);
    assert_quiet(&page);
    drop(browser);
    desk.stop();
}

/// However many rows the panels have, on a low screen too, the conversation keeps room, the field stays on
/// screen and keeps the keys.
#[test]
fn a_tall_panel_leaves_room_for_the_conversation_and_the_field() {
    const TALL_PANEL: &str = r#"
makima.api.register_command({
  name = "panel", tui_only = true, description = "Opens a tall panel",
  handler = function()
    local buf = makima.ui.buf()
    for row = 1, 24 do
      buf:line({ { "row " .. row .. " of the panel" } })
    end
    makima.ui.open_win(buf, { split = "panel", height = 26, title = " Panel ", focus = false })
  end,
})
"#;
    const FIELD: &str = "document.querySelector('[aria-label=Message]')";
    const LEAST_CONVERSATION_PX: f64 = 60.0;
    let mut desk = Machine::new();
    desk.home.set_init(TALL_PANEL);
    start_threads(&mut desk, &[PROMPT]);
    let browser = Browser::start();
    let page = desk.browse(&browser, Screen::Low);
    page.click(PROMPT);
    page.wait_for_text(ANSWER);
    page.click("Message");
    page.write("/panel");
    page.press("Enter");
    page.wait_for_text("row 24 of the panel");
    let conversation =
        page.eval("document.querySelector('.conversation').getBoundingClientRect().height");
    assert!(
        conversation.as_f64().unwrap() >= LEAST_CONVERSATION_PX,
        "the conversation has {conversation}px"
    );
    let is_field_seen = format!(
        "(() => {{ const field = {FIELD}.closest('.composer').getBoundingClientRect(); \
        return field.top >= 0 && field.bottom <= innerHeight; }})()"
    );
    assert_eq!(page.eval(&is_field_seen), true);
    let scrolls = "(() => { const panels = document.querySelector('.panels'); \
        return panels.scrollHeight > panels.clientHeight; })()";
    assert_eq!(page.eval(scrolls), true);
    assert_eq!(
        page.eval(&format!("document.activeElement === {FIELD}")),
        true
    );
    assert_quiet(&page);
    drop(browser);
    desk.stop();
}

/// Nobody should allow what they did not see.
#[test]
fn a_long_command_is_read_on_the_way_to_allow() {
    const ROWS: usize = 40;
    const ASK: &str = "document.querySelector('.ask')";
    const SCOPES: &str = "document.querySelector('.scopes')";
    let mut desk = Machine::new();
    start_threads(&mut desk, &[PROMPT]);
    let browser = Browser::start();
    let page = desk.browse(&browser, Screen::Phone);
    page.click(PROMPT);
    page.wait_for_text(ANSWER);
    send(&page, "go on");
    let rows: Vec<String> = (0..ROWS).map(|row| format!("echo row {row}")).collect();
    let turn = desk.home.provider.next_turn();
    turn.call("bash", &json!({ "command": rows.join("\n") }));
    page.wait_until(&format!("{ALLOW} !== undefined"));

    let is_whole = format!("{SCOPES}.scrollHeight <= {SCOPES}.clientHeight");
    assert_eq!(page.eval(&is_whole), true, "it scrolls by itself");
    let bottom = |it: &str| format!("{it}.getBoundingClientRect().bottom");
    let is_in_view = format!("{} <= {}", bottom(ALLOW), bottom(ASK));
    assert_eq!(page.eval(&is_in_view), false, "before the command was read");
    page.eval(&format!("{ASK}.scrollTo(0, {ASK}.scrollHeight)"));
    page.wait_until(&is_in_view);
    page.click("Allow");
    desk.home.provider.next_turn().finish("done");
    page.wait_for_text("done");
    assert_quiet(&page);
    drop(browser);
    desk.stop();
}

/// `/history` of the worker's machine, in the window of the plugin: the buttons of its footer delete one
/// entry, and the one after it goes out again.
#[test]
fn an_earlier_prompt_is_deleted_and_sent_again_from_the_page() {
    const FIRST: &str = "alpha one";
    const GONE: &str = "beta two";
    const WINDOW: &str = "document.querySelector('.window')";
    let mut desk = Machine::new();
    start_threads(&mut desk, &[PROMPT]);
    let browser = Browser::start();
    let page = desk.browse(&browser, Screen::Phone);
    page.click(PROMPT);
    page.wait_for_text(ANSWER);
    for text in [FIRST, GONE] {
        send(&page, text);
        desk.home.provider.next_turn().finish(ANSWER);
        page.wait_until("document.querySelector('.composer textarea').value === ''");
    }
    send(&page, "/history");
    page.wait_until(&format!("{WINDOW}?.innerText.includes('Prompt history')"));
    page.click("Ctrl+D delete");
    page.wait_for_text("Press Ctrl+D again");
    page.click("Ctrl+D delete");
    page.click("Enter use");
    page.wait_until(&format!("{WINDOW} === null"));
    page.wait_until(&format!(
        "document.querySelector('.composer textarea').value === '{FIRST}'"
    ));
    page.click("Send");
    let request = desk.home.provider.next_turn().request;
    assert_eq!(request.matches(FIRST).count(), 2, "{request}");
    assert_eq!(request.matches(GONE).count(), 1, "{request}");
    assert_quiet(&page);
    drop(browser);
    desk.stop();
}

/// With several questions, nothing goes out until all have an answer.
#[test]
fn an_own_answer_is_one_answer_and_whole() {
    const OWN: &str = "document.querySelectorAll('.ask fieldset input')";
    const FEEDBACK: &str = "both were wrong";
    let mut desk = Machine::new();
    start_threads(&mut desk, &[PROMPT]);
    let browser = Browser::start();
    let page = desk.browse(&browser, Screen::Phone);
    page.click(PROMPT);
    page.wait_for_text(ANSWER);
    let took_it = "dispatchEvent(new DragEvent('drop', { bubbles: true, cancelable: true }))";
    assert_eq!(
        page.eval(&format!(
            "!document.querySelector('.conversation').{took_it}"
        )),
        true,
        "the browser would open a dropped file"
    );

    send(&page, "go on");
    let ask = |text: &str| {
        let options = [json!({ "label": "left" }), json!({ "label": "right" })];
        json!({ "question": text, "header": text, "options": options })
    };
    let questions = json!({ "questions": [ask("first?"), ask("second?")] });
    desk.home.provider.next_turn().call("question", &questions);
    page.wait_for_text("second?");
    page.wait_until("!document.querySelector('.ask input').matches(':disabled')");
    page.eval(&format!("{OWN}[0].focus()"));
    page.write("neither");
    page.eval(&format!("{OWN}[1].focus()"));
    page.write("half");
    page.eval("document.activeElement.dispatchEvent(new KeyboardEvent('keydown', { key: 'Enter', isComposing: true, bubbles: true }))");
    page.eval("document.querySelectorAll('.ask .option')[0].click()");
    page.wait_until(&format!("{OWN}[0]?.value === ''"));
    page.eval("document.querySelector('.ask textarea').focus()");
    page.write(FEEDBACK);
    page.click("Answer");
    let request = desk.home.provider.next_turn().request;
    assert!(request.contains("half") && !request.contains("neither"));
    assert!(request.contains(FEEDBACK), "{request}");
    assert_quiet(&page);
    drop(browser);
    desk.stop();
}

const PLUGIN: &str = r##"
makima.setup({ always_yolo = true })
makima.api.register_command({
  name = "board", tui_only = true, description = "Opens a window",
  handler = function(_, ctx)
    local buf = makima.ui.buf()
    buf:line({ { "a window of the worker", { fg = "#ff0000", bold = true } } })
    local win = makima.ui.open_win(buf, { title = " Board ", width = 40, height = 6, footer = { { "q", "go on" } } })
    while true do
      local ev = win:recv()
      if not ev or ev.type == "close" then return end
      if ev.type == "key" then
        if ev.key == "q" then win:close() break end
        buf:set_lines({ "it got " .. ev.key })
      end
    end
    local picked = makima.ui.open_list_picker({ "alpha", "beta" }, { title = "Choose one" })
    makima.ui.toast({ title = "Picked", body = "number " .. picked.index })
  end,
})
makima.api.register_command({
  name = "paint", tui_only = false, description = "Takes a colour",
  arguments = { { name = "colour", type = "enum", choices = { "crimson", "teal" } } },
  handler = function(opts) makima.notify("painted " .. opts.values.colour) end,
})
makima.keymap.set("n", "<C-y>", function() makima.notify("the key was pressed") end, { desc = "Says so" })
makima.ui.set_status_hint({ { "^Y", "bold" }, { " says so", "dim" } })
makima.ui.bar.set("mine", { bar = "bottom", side = "left", order = 1, content = "MY-BAR" })
makima.api.register_command({
  name = "menu", tui_only = true, description = "Opens a menu",
  handler = function() assert(makima.ui.action("permission_menu", { anchor = "mine" })) end,
})
makima.api.register_command({
  name = "cells", tui_only = true, description = "Says how large the screen is",
  handler = function()
    local size = makima.ui.terminal_size()
    makima.notify(("%d by %d cells"):format(size.cols, size.rows))
  end,
})
makima.api.register_command({
  name = "note", tui_only = true, description = "Edits a file",
  handler = function(_, ctx)
    makima.ui.open_editor(makima.uv.cwd() .. "/note.txt")
  end,
})
"##;

/// What the thread's worker draws and asks on the other machine works in a browser, on a phone's
/// screen.
#[test]
fn ui_bridge() {
    let (desk, mut laptop) = pair();
    desk.home.set_init(PLUGIN);
    desk.home.let_it_see();
    let mut new = on(&desk.node);
    new.prompt = Some(PROMPT.to_owned());
    let started = laptop.start(new).unwrap();
    let info = laptop.wait_for("the thread", |laptop| laptop.thread(&started.thread));
    let folder = Path::new(&info.cwd);
    fs::write(folder.join("needle-in-there"), "").unwrap();
    fs::write(folder.join("note.txt"), "before\r\nit").unwrap();
    let mut other = laptop.follow(&desk.node, &started.thread, "other");
    let browser = Browser::start();
    let page = laptop.browse(&browser, Screen::Phone);
    page.picture("list-phone");
    page.click(PROMPT);
    page.wait_for_text("Send");
    let command = format!(
        "echo live one; {}; seq 5001 5300; echo live two",
        until_there("go")
    );
    desk.home
        .provider
        .next_turn()
        .call("bash", &json!({ "command": command }));
    page.wait_for_text("live one");
    fs::write(folder.join("go"), "").unwrap();
    let turn = desk.home.provider.next_turn();
    page.wait_for_text("live two");
    turn.finish("**bold** and `code`");
    page.wait_until("document.querySelector('.markdown strong')?.textContent === 'bold'");
    // A long output is folded until it is clicked, which the tool's plugin answers.
    page.wait_until_gone("5100");
    page.wait_until("document.querySelector('.tool .row') !== null");
    page.eval("document.querySelector('.tool .row').click()");
    page.wait_for_text("5100");
    send(&page, "/board");
    page.wait_for_text("a window of the worker");
    let style = "(({ color, fontWeight }) => [color, fontWeight])(getComputedStyle([...document.querySelectorAll('span')].findLast((it) => it.textContent === 'a window of the worker')))";
    assert_eq!(page.eval(style), json!(["rgb(255, 0, 0)", "700"]));
    // This client acted last, so plugins fill the bars from what it says that it shows.
    other.wait_method(BAR);
    page.wait_until("document.querySelector('.bar.bottom')?.innerText.includes('slow') ?? false");
    page.picture("window-phone");
    page.press("k");
    page.wait_for_text("it got k");
    page.click("ArrowDown");
    page.wait_for_text("it got down");
    page.click("q");
    page.wait_for_text("Choose one");
    page.click("beta");
    page.wait_for_text("number 2");
    page.picture("toast-phone");
    page.click("Dismiss");
    page.wait_until_gone("number 2");

    page.click("Message");
    page.write("/paint ");
    page.wait_for_text("crimson");
    page.click("teal");
    page.click("Send");
    page.wait_for_text("painted teal");

    send(&page, "/cells");
    page.wait_for_text(" cells");
    let fits = page.eval(
        "(() => {
            const [, columns, rows] = /(\\d+) by (\\d+) cells/.exec(document.body.innerText);
            const cell = document.querySelector('.cell').getBoundingClientRect();
            const near = (cells, one, room) => cells * one <= room && (cells + 6) * one > room;
            return near(columns, cell.width / 10, innerWidth) && near(rows, cell.height, innerHeight);
        })()",
    );
    assert_eq!(fits, true);

    page.click("Message");
    page.write("see @need");
    page.wait_for_text("needle-in-there");
    page.click("needle-in-there");
    let picture = laptop.home.place.0.join("pixel.png");
    fs::write(&picture, PICTURE).unwrap();
    page.attach(&picture);
    page.wait_until("document.querySelector('.pictures img')?.naturalWidth === 1");
    page.click("Send");
    let turn = desk.home.provider.next_turn();
    assert!(turn.request.contains("see @needle-in-there"));
    assert!(turn.request.contains("data:image/png;base64,iVBOR"));
    page.wait_until("document.querySelector('.user img')?.naturalWidth === 1");
    turn.finish(ANSWER);
    page.wait_for_text(ANSWER);
    // Whoever did not scroll up sees what is new.
    page.wait_until(
        "(({ scrollHeight, scrollTop, clientHeight }) => scrollHeight - scrollTop - clientHeight < 2)(document.querySelector('.conversation'))",
    );

    page.wait_for_text("^Y says so");
    page.click("Keys");
    page.click("Says so");
    page.wait_for_text("the key was pressed");
    page.click("Dismiss");
    page.wait_until_gone("the key was pressed");
    page.click("Message");
    page.eval("document.activeElement.dispatchEvent(new KeyboardEvent('keydown', { key: 'y', ctrlKey: true, bubbles: true, cancelable: true }))");
    page.wait_for_text("the key was pressed");
    // A plugin has this key too, and the page has to be reloaded with something.
    let reload = "document.activeElement.dispatchEvent(new KeyboardEvent('keydown', { key: 'r', ctrlKey: true, bubbles: true, cancelable: true }))";
    assert_eq!(page.eval(reload), true);
    // The bundled plugin names the model.
    page.wait_until("document.querySelector('.writer')?.textContent === 'slow'");

    send(&page, "/menu");
    page.wait_for_text("Allow everything");
    // What is typed filters, and Enter chooses. It does not close the dialog.
    page.wait_until("document.activeElement?.getAttribute('aria-label') === 'Filter'");
    page.write("ask before");
    page.wait_until_gone("Allow everything");
    page.press("Enter");
    page.wait_until_gone("Ask before a tool runs");

    send(&page, "/note");
    page.wait_for_text("Save");
    page.wait_until("document.activeElement === document.querySelector('.editor')");
    page.eval("document.querySelector('.editor').select()");
    page.write("after\nit");
    // Closed by mistake, nothing is lost.
    page.press("Escape");
    page.wait_for_text("Throw it away");
    assert_eq!(
        page.eval("document.querySelector('.editor').value"),
        "after\nit"
    );
    page.picture("editor-phone");
    page.click("Save");
    poll_until("the file to be saved", || {
        fs::read_to_string(folder.join("note.txt")).unwrap() == "after\r\nit"
    });
    assert_quiet(&page);
    drop(browser);
    desk.stop();
    laptop.stop();
}

/// Models, tools and repositories write whatever they like.
#[test]
fn what_others_wrote_stays_text() {
    const HOSTILE: &str = "<img src=x onerror=\"window.pwned=1\"><script>window.pwned=1</script>";
    let mut desk = Machine::new();
    desk.home.set_init(YOLO);
    let new = New {
        prompt: Some(format!("{HOSTILE} title")),
        ..New::default()
    };
    desk.start(new).unwrap();
    let turn = desk.home.provider.next_turn();
    let command = format!("printf '%s' '{HOSTILE}'");
    turn.call("bash", &json!({ "command": command }));
    let links =
        "[bad](javascript:window.pwned=1) [data](data:text/html,x) [good](https://example.org/a)";
    let answer =
        format!("{HOSTILE}\n\n# {HOSTILE}\n\n{links}\n\n| {HOSTILE} |\n|---|\n| {HOSTILE} |");
    desk.home.provider.next_turn().finish(&answer);
    let browser = Browser::start();
    let page = desk.browse(&browser, Screen::Desktop);
    page.wait_for_text("<img src=x");
    page.click("<img src=x");
    page.wait_for_text("good");
    page.wait_for_text("printf");
    page.wait_until("document.querySelectorAll('.tool .lines, .tool .output').length === 1");
    page.picture("hostile-desktop");
    assert_eq!(page.eval("window.pwned ?? null"), Value::Null);
    let inside = "document.querySelectorAll('#root img, #root script, #root iframe').length";
    assert_eq!(page.eval(inside), 0);
    let links = page.eval(
        "[...document.querySelectorAll('a')].map((a) => [a.textContent, a.href, a.rel, a.target])",
    );
    let safe = "noopener noreferrer";
    assert_eq!(
        links,
        json!([["good", "https://example.org/a", safe, "_blank"]])
    );
    assert_quiet(&page);

    // Even a mistake in the page itself could not make HTML or run what is not its own.
    let html = "try { document.body.innerHTML = '<b>x</b>'; 'made' } catch (e) { e.name }";
    assert_eq!(page.eval(html), "TypeError");
    let elsewhere = "fetch('http://localhost:1/').then(() => 'sent', () => 'blocked')";
    assert_eq!(page.eval(elsewhere), "blocked");
    drop(browser);
    desk.stop();
}

/// The answer to one request, as another program or a page that found the port would send it. A
/// socket that was let in stays open, so of that only the head is read.
fn ask_raw(address: &str, request: &str) -> String {
    let mut stream = TcpStream::connect(address).unwrap();
    stream
        .write_all(request.replace('\n', "\r\n").as_bytes())
        .unwrap();
    let mut answer = Vec::new();
    let mut reader = IoReader::new(stream);
    while !answer.ends_with(b"\r\n\r\n") {
        let mut byte = [0];
        match reader.read(&mut byte) {
            Ok(1) => answer.push(byte[0]),
            _ => break,
        }
    }
    if !answer.starts_with(SWITCHED) {
        reader.read_to_end(&mut answer).unwrap();
    }
    String::from_utf8_lossy(&answer).into_owned()
}

/// Other pages in the same browser, and names that were made to point at this machine.
#[test]
fn the_web_server_answers_nobody_else() {
    ukai_web::check_page().unwrap();
    let desk = Machine::new();
    let web = desk.web();
    let page = ask_raw(&web, &format!("GET / HTTP/1.1\nhost: {web}\n\n"));
    assert!(page.starts_with("HTTP/1.1 200"), "{page}");
    for header in [
        &format!("content-security-policy: {CONTENT_POLICY}"),
        &format!("server: {SERVER}"),
        "referrer-policy: no-referrer",
        "x-content-type-options: nosniff",
    ] {
        assert!(page.contains(header), "{page}");
    }
    assert!(!page.contains("access-control-allow"), "{page}");
    let rebound = ask_raw(&web, "GET / HTTP/1.1\nhost: evil.example\n\n");
    assert!(rebound.starts_with("HTTP/1.1 421"), "{rebound}");
    assert!(rebound.ends_with(WRONG_HOST), "{rebound}");

    let socket = |origin: &str| {
        ask_raw(
            &web,
            &format!(
                "GET /socket HTTP/1.1\nhost: {web}\norigin: {origin}\nupgrade: websocket\nconnection: Upgrade\nsec-websocket-version: 13\nsec-websocket-key: dGhlIHNhbXBsZSBub25jZQ==\n\n"
            ),
        )
    };
    let own = socket(&format!("http://{web}"));
    assert!(own.as_bytes().starts_with(SWITCHED), "{own}");
    let foreign = socket("http://evil.example");
    assert!(foreign.starts_with("HTTP/1.1 403"), "{foreign}");
    assert!(foreign.ends_with(WRONG_ORIGIN), "{foreign}");

    // The same from a real page of another origin.
    let browser = Browser::start();
    let other = browser.open(
        &format!("http://localhost:{}/", desk.home.place.2),
        Screen::Desktop,
    );
    other.wait_for_text("not logged in");
    let tries = format!(
        "new Promise((done) => {{
            const socket = new WebSocket('ws://{web}/socket');
            socket.onopen = () => done('open'); socket.onerror = () => done('refused');
        }})"
    );
    assert_eq!(other.eval(&tries), "refused");
    drop(browser);
    desk.stop();
}

/// A login address works once, what a browser gets for it lasts, and logging out ends it at once.
/// What the daemon answers to a page that shows the code of {address}.
fn says_hello(page: &Page, address: &str, protocol_version: u32) -> String {
    let code = address.split("#login=").nth(1).unwrap();
    shows_token(page, code, protocol_version)
}

/// What the daemon answers to a page that shows {token}.
fn shows_token(page: &Page, token: &str, protocol_version: u32) -> String {
    let hello = json!({ "jsonrpc": "2.0", "id": 1, "method": ukai_protocol::HELLO, "params": Hello {
        protocol_version,
        token: token.to_owned(),
        client: "another page".to_owned(),
        ignores_pushes: false,
        replaces: None,
    } });
    let answer = page.eval(&format!(
        "new Promise((done) => {{
            const socket = new WebSocket(`ws://${{location.host}}/socket`);
            socket.onopen = () => socket.send(new TextEncoder().encode({} + '\\n'));
            socket.onmessage = (event) => event.data.text().then(done);
        }})",
        json!(hello.to_string())
    ));
    answer.as_str().unwrap().to_owned()
}

/// What the daemon says to a page that shows {token} and then ends its own login, until it hangs up.
fn ends_own_login(page: &Page, token: &str) -> String {
    let hello = json!({ "jsonrpc": "2.0", "id": 1, "method": ukai_protocol::HELLO, "params": Hello {
        protocol_version: UKAI_VERSION,
        token: token.to_owned(),
        client: "another page".to_owned(),
        ignores_pushes: false,
        replaces: None,
    } });
    let end = json!({ "jsonrpc": "2.0", "id": 2, "method": "_ukai/web/end_login", "params": { "login": null } });
    let said = page.eval(&format!(
        "new Promise((done) => {{
            const socket = new WebSocket(`ws://${{location.host}}/socket`);
            const say = (line) => socket.send(new TextEncoder().encode(line + '\\n'));
            const lines = [];
            let read = Promise.resolve();
            socket.onopen = () => say({});
            socket.onmessage = (event) => {{
                read = read.then(() => event.data.text()).then((text) => {{
                    if (lines.push(text) === 1) say({});
                }});
            }};
            socket.onclose = () => read.then(() => done(lines.join('')));
        }})",
        json!(hello.to_string()),
        json!(end.to_string()),
    ));
    said.as_str().unwrap().to_owned()
}

/// Only pages have it, and they come through the door for pages.
#[test]
fn the_token_of_a_browser_counts_only_for_the_page() {
    let mut desk = Machine::new();
    let address: String = desk.ask(&Request::LogInBrowser {});
    let browser = Browser::start();
    let page = browser.open(&format!("http://{}/", desk.web()), Screen::Desktop);
    page.wait_for_text("not logged in");
    let welcome: Value = serde_json::from_str(&says_hello(&page, &address, UKAI_VERSION)).unwrap();
    let hello = Hello {
        protocol_version: UKAI_VERSION,
        token: welcome["result"]["device_token"]
            .as_str()
            .unwrap()
            .to_owned(),
        client: "no page".to_owned(),
        ignores_pushes: false,
        replaces: None,
    };
    let port = ukai_client::find(&desk.home.place.state()).unwrap().port;
    let refused = Ukai::connect_with(port, &hello).err().unwrap().to_string();
    assert!(
        refused.contains(&Refusal::WrongToken.to_string()),
        "{refused}"
    );
}

#[test]
fn a_browser_is_let_in_once_and_stays_until_it_is_logged_out() {
    let mut desk = Machine::new();
    let address: String = desk.ask(&Request::LogInBrowser {});
    let (first, second) = (Browser::start(), Browser::start());
    let old = first.open(&format!("http://{}/", desk.web()), Screen::Desktop);
    old.wait_for_text("not logged in");
    let refusal = Refusal::ProtocolVersion {
        daemon: UKAI_VERSION,
        client: UKAI_VERSION + 1,
    };
    let refused = says_hello(&old, &address, UKAI_VERSION + 1);
    assert!(refused.contains(&refusal.to_string()), "{refused}");

    // The code is still good.
    let page = first.open(&address, Screen::Desktop);
    page.wait_for_text("No threads yet");
    let late = second.open(&address, Screen::Desktop);
    late.wait_for_text("makima ukai web");
    drop(second);

    page.reload();
    page.wait_for_text("No threads yet");
    // The daemon goes and comes back under the page.
    let Machine {
        home, host, cli, ..
    } = desk;
    drop(cli);
    host.stop();
    page.wait_for_text(NO_DAEMON);
    // An alert that changes is read out again, so it has the seconds beside it.
    page.wait_until("document.querySelector('[role=alert] [aria-hidden=true]')?.textContent.endsWith(' s') ?? false");
    let host = Host::start(&home.place);
    let mut desk = Machine::on(home, host);
    page.wait_until_gone(NO_DAEMON);
    page.wait_for_text("No threads yet");

    let unused: String = desk.ask(&Request::LogInBrowser {});
    desk.ask::<Value>(&Request::LogOutBrowsers {});
    page.wait_for_text("makima ukai web");
    let refused = says_hello(&page, &unused, UKAI_VERSION);
    assert!(
        refused.contains(&Refusal::WrongToken.to_string()),
        "{refused}"
    );
    page.reload();
    page.wait_for_text("makima ukai web");
    drop(first);
    desk.stop();
}

/// A copy of the token, as in a backup of the browser, lets nobody in after the browser forgot it.
#[test]
fn a_browser_that_forgets_its_login_ends_it_and_leaves_the_others() {
    let mut desk = Machine::new();
    let (first, second) = (Browser::start(), Browser::start());
    let page = desk.browse(&first, Screen::Desktop);
    let other = desk.browse(&second, Screen::Desktop);
    let copied = page.eval(TOKEN_OF_PAGE);
    page.click("Machines");
    page.click("Forget this browser");
    page.click("Forget");
    page.wait_for_text(NOT_LOGGED_IN);
    // The page forgets at once, and does not wait for the daemon.
    poll_until("the login to end", || {
        let logins: Vec<BrowserLogin> = desk.ask(&Request::ListBrowserLogins {});
        logins.len() == 1
    });
    let refused = shows_token(&page, copied.as_str().unwrap(), UKAI_VERSION);
    assert!(
        refused.contains(&Refusal::WrongToken.to_string()),
        "{refused}"
    );
    other.reload();
    other.wait_for_text(LOGGED_IN);
    assert_quiet(&other);
    drop((first, second));
    desk.stop();
}

/// So a page that forgets can tell whether its login still counts.
#[test]
fn a_browser_hears_that_its_login_ended_before_the_daemon_hangs_up() {
    let mut desk = Machine::new();
    let browser = Browser::start();
    let page = desk.browse(&browser, Screen::Desktop);
    let token = page.eval(TOKEN_OF_PAGE);
    let said = ends_own_login(&page, token.as_str().unwrap());
    let mut said_lines = said
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap());
    let is_ended = |said: Value| said["id"] == 2 && said.get("result") == Some(&Value::Null);
    assert!(said_lines.any(is_ended), "{said}");
    page.wait_for_text(NOT_LOGGED_IN);
    let logins: Vec<BrowserLogin> = desk.ask(&Request::ListBrowserLogins {});
    assert_eq!(logins, []);
    drop(browser);
    desk.stop();
}

/// The notice is beside what a page shows that is not logged in.
#[test]
fn a_browser_that_forgets_without_its_daemon_says_that_its_login_still_counts() {
    let mut desk = Machine::new();
    let browser = Browser::start();
    let page = desk.browse(&browser, Screen::Desktop);
    let Machine {
        home, host, cli, ..
    } = desk;
    drop(cli);
    host.stop();
    page.wait_for_text(NO_DAEMON);
    page.click("Machines");
    page.click("Forget this browser");
    page.click("Forget");
    page.wait_for_text(NOT_LOGGED_IN);
    page.wait_for_text(STILL_LET_IN);
    drop(browser);
    Machine::with(home).stop();
}

/// One browser has one login, so that Forget ends all that it had. A tab that was open goes on
/// with the new one.
#[test]
fn a_browser_that_logs_in_again_ends_the_login_that_it_had() {
    const TITLE: &str = "after the new login";
    let mut desk = Machine::new();
    let browser = Browser::start();
    let page = desk.browse(&browser, Screen::Desktop);
    let before = page.eval(TOKEN_OF_PAGE);
    let address: String = desk.ask(&Request::LogInBrowser {});
    let again = browser.open(&address, Screen::Desktop);
    again.wait_until(&format!("{TOKEN_OF_PAGE} !== {before}"));
    let now = again.eval(TOKEN_OF_PAGE);
    let logins: Vec<BrowserLogin> = desk.ask(&Request::ListBrowserLogins {});
    let ids: Vec<String> = logins.into_iter().map(|login| login.id).collect();
    assert_eq!(ids, [login_of(now.as_str().unwrap())]);
    let refused = shows_token(&again, before.as_str().unwrap(), UKAI_VERSION);
    assert!(
        refused.contains(&Refusal::WrongToken.to_string()),
        "{refused}"
    );
    assert_quiet(&again);
    // The daemon hung up on the first tab, so only a new connection brings the thread there.
    start_threads(&mut desk, &[TITLE]);
    page.wait_for_text(TITLE);
    page.reload();
    page.wait_for_text(TITLE);
    assert_eq!(page.eval(TOKEN_OF_PAGE), now);
    assert_quiet_but_for_the_link(&page);
    drop(browser);
    desk.stop();
}

/// The logins that `makima ukai web --logins` lists, one id in each line.
fn listed_logins(desk: &Machine) -> Vec<String> {
    let listed = desk
        .home
        .command()
        .args(["ukai", "web", "--logins"])
        .output();
    let listed = listed.unwrap();
    assert!(listed.status.success(), "{listed:?}");
    let listed = String::from_utf8(listed.stdout).unwrap();
    let ids = listed
        .lines()
        .filter_map(|line| line.split_whitespace().next());
    ids.map(str::to_owned).collect()
}

#[test]
fn the_command_line_lists_the_logins_and_ends_one() {
    let mut desk = Machine::new();
    let (first, second) = (Browser::start(), Browser::start());
    let page = desk.browse(&first, Screen::Desktop);
    let [login] = <[String; 1]>::try_from(listed_logins(&desk)).unwrap();
    let other = desk.browse(&second, Screen::Desktop);
    let listed = listed_logins(&desk);
    assert_eq!(listed.len(), 2, "{listed:?}");
    assert!(listed.contains(&login), "{listed:?}");
    let logins: Vec<BrowserLogin> = desk.ask(&Request::ListBrowserLogins {});
    assert!(logins.iter().all(|login| login.online), "{logins:?}");

    let log_out = || {
        let args = ["ukai", "web", "--log-out", &login];
        desk.home.command().args(args).output().unwrap()
    };
    let ended = log_out();
    assert!(ended.status.success(), "{ended:?}");
    page.wait_for_text(NOT_LOGGED_IN);
    other.reload();
    other.wait_for_text(LOGGED_IN);
    let left = listed_logins(&desk);
    assert!(!left.contains(&login), "{left:?}");
    assert_eq!(left.len(), 1, "{left:?}");
    let again = String::from_utf8(log_out().stderr).unwrap();
    assert!(again.contains(UNKNOWN_LOGIN), "{again}");
    assert_quiet(&other);
    drop((first, second));
    desk.stop();
}

/// The address only changes what is behind the `#` of the page that is there.
#[test]
fn an_address_lets_in_the_page_that_is_open_and_all_tabs_forget_together() {
    const IS_EMPTY: &str = "localStorage['ukai.core'] === undefined";
    let mut desk = Machine::new();
    let address: String = desk.ask(&Request::LogInBrowser {});
    let browser = Browser::start();
    let page = browser.open(&format!("http://{}/", desk.web()), Screen::Desktop);
    page.wait_for_text("not logged in");
    page.eval_and_load("void (location.hash = '#%')");
    page.wait_until("location.hash === ''");
    page.wait_for_text("not logged in");
    page.eval_and_load(&format!("void (location.href = {})", json!(address)));
    page.wait_for_text("No threads yet");
    assert_eq!(page.eval("location.hash"), "");

    let other = browser.open(&format!("http://{}/", desk.web()), Screen::Desktop);
    other.wait_for_text("No threads yet");
    page.click("Machines");
    page.click("Forget this browser");
    page.click("Forget");
    for tab in [&page, &other] {
        tab.wait_for_text("not logged in");
        tab.wait_until(IS_EMPTY);
        assert_quiet(tab);
    }
    other.reload();
    other.wait_for_text("not logged in");
    drop(browser);
    desk.stop();
}

/// A thread whose folder is gone can be read, and goes on once the folder is back.
#[test]
fn a_thread_without_its_folder_is_read_in_the_browser() {
    let mut desk = Machine::new();
    let project = desk.add_project("app");
    let new = New {
        project: Some(project.id),
        prompt: Some(PROMPT.to_owned()),
        ..New::default()
    };
    let id = desk.start(new).unwrap().thread;
    desk.home.provider.next_turn().finish(ANSWER);
    desk.host.wait_idle(&id);
    desk.ask::<Value>(&Request::StopThread {
        machine: desk.node.clone(),
        thread: id,
    });
    let moved = desk.home.place.0.join("moved");
    fs::rename(desk.home.place.project(), &moved).unwrap();
    let browser = Browser::start();
    let page = desk.browse(&browser, Screen::Desktop);
    page.wait_for_text("its folder is gone");
    page.click(PROMPT);
    page.wait_for_text(ANSWER);
    page.wait_for_text("nothing can run here");
    assert_eq!(
        page.eval("document.querySelector('.composer')"),
        Value::Null
    );
    page.click("Relocate the project");
    page.wait_for_text("Where is app now?");
    page.eval("document.querySelector('.dialog input').select()");
    page.write(moved.to_str().unwrap());
    page.click("Relocate");
    page.wait_until("document.querySelector('.composer') !== null");
    send(&page, "go on");
    let turn = desk.home.provider.next_turn();
    assert!(turn.request.contains("go on"));
    turn.finish("the second answer");
    page.wait_for_text("the second answer");
    assert_quiet(&page);
    drop(browser);
    desk.stop();
}

/// The web client as a web server elsewhere would send it to a phone.
fn page_elsewhere() -> String {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let address = listener.local_addr().unwrap();
    thread::spawn(move || {
        for stream in listener.incoming() {
            thread::spawn(move || {
                let mut stream = stream.unwrap();
                let mut reader = IoReader::new(stream.try_clone().unwrap());
                let mut first = String::new();
                reader.read_line(&mut first).unwrap_or(0);
                let mut line = String::new();
                while reader.read_line(&mut line).unwrap_or(0) > 2 {
                    line.clear();
                }
                let path = first.split(' ').nth(1).unwrap_or_default();
                let name = path.trim_start_matches('/');
                let name = if name.is_empty() { "index.html" } else { name };
                let head = match ukai_web::asset(name) {
                    Some(asset) => format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: {}\r\ncontent-encoding: gzip\r\nconnection: close\r\ncontent-length: {}\r\n\r\n",
                        asset.kind,
                        asset.gzip.len()
                    ),
                    None => {
                        "HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                            .to_owned()
                    }
                };
                let _ = stream.write_all(head.as_bytes());
                if let Some(asset) = ukai_web::asset(name) {
                    let _ = stream.write_all(asset.gzip);
                }
            });
        }
    });
    format!("http://{address}/")
}

/// The modules of the code on the page, row by row. A module is dark where the shape is filled.
fn code_on(page: &Page) -> Value {
    page.eval(
        "(() => {
            const code = document.querySelector('.dialog svg.qr');
            const { x, width } = code.viewBox.baseVal;
            const count = [...Array(width + 2 * x).keys()];
            const shape = code.querySelector('path');
            const isDark = (x, y) => shape.isPointInFill(new DOMPoint(x + 0.5, y + 0.5));
            return count.map((y) => count.map((x) => isDark(x, y)));
        })()",
    )
}

/// One button and one code for phones and machines.
#[test]
fn a_device_is_added_from_the_page() {
    const HEARS_COPIES: &str = "void Object.defineProperty(navigator, 'clipboard', {
        value: { writeText: async (text) => { window.copied = text; } },
    })";
    const LEAST_WIDTH: f64 = 250.0;
    let phone_page = "https://phone.example/ukai/";
    let relay = TestRelay::start();
    let home = Home::new();
    let host = Host::start_behind(
        &home.place,
        NetworkAccess::Host,
        Relay::Custom(relay.url()),
        Some(phone_page.to_owned()),
    );
    let mut desk = Machine::on(home, host);
    let mut laptop = Machine::new();
    let browser = Browser::start();
    let page = desk.browse(&browser, Screen::Phone);
    page.click("Machines");
    page.click("Add a device");
    page.wait_for_text("makima ukai enroll");
    page.picture("add-device-phone");
    page.eval(HEARS_COPIES);
    page.click("Copy the command");
    let command = page.eval("window.copied");
    let command = command.as_str().unwrap();
    let url = page.eval("document.querySelector('.invitation .command').textContent");
    let url = url.as_str().unwrap();
    let phone_ticket = url.strip_prefix(&format!("{phone_page}#")).unwrap();
    assert!(phone_ticket.contains(&relay.url()), "{phone_ticket}");
    assert!(!command.contains(phone_ticket), "{command}");

    let code = QrCode::with_error_correction_level(url, EcLevel::L).unwrap();
    let modules: Vec<bool> = code
        .to_colors()
        .into_iter()
        .map(|module| module == Color::Dark)
        .collect();
    let rows: Vec<&[bool]> = modules.chunks(code.width()).collect();
    assert_eq!(code_on(&page), json!(rows));
    let width = page.eval("document.querySelector('.qr').getBoundingClientRect().width");
    assert!(width.as_f64().unwrap() > LEAST_WIDTH, "{width}");

    let ticket = command.to_owned();
    laptop.ask::<()>(&Request::Enroll { ticket });
    page.wait_for_text("is one of your devices now");
    page.wait_until("document.querySelector('.dialog') === null");

    page.click("Revoke");
    page.wait_for_text("It is shut out of all your machines");
    page.wait_for_text(REVOKED_THREADS_GO_ON);
    page.click("Revoke");
    page.wait_until(
        "[...document.querySelectorAll('.said')].some((it) => it.innerText.includes('is shut out'))",
    );
    page.wait_until("document.querySelector('.dialog') === null");
    assert_quiet(&page);
    drop(browser);
    desk.stop();
    laptop.stop();
}

#[test]
fn a_code_without_a_relay_says_why_a_browser_cannot_use_it() {
    let mut desk = Machine::new();
    let Invitation { phone_ticket, .. } = desk.ask(&Request::Invite {});
    let browser = Browser::start();
    let page = browser.open(
        &format!("{}#{phone_ticket}", page_elsewhere()),
        Screen::Phone,
    );
    page.wait_for_text("This code names no relay");
    drop(browser);
    desk.stop();
}

/// A phone is let in with a code, uses the threads of every machine through a relay, finds another
/// machine when the one it knows is away, and is shut out for good.
#[test]
fn phone_client() {
    let relay = TestRelay::start();
    let behind = |phone_page: Option<String>| {
        let home = Home::new();
        let relay = Relay::Custom(relay.url());
        let host = Host::start_behind(&home.place, NetworkAccess::Host, relay, phone_page);
        Machine::on(home, host)
    };
    let (mut desk, mut laptop) = (behind(Some(page_elsewhere())), behind(None));
    join(&mut desk, &mut laptop);
    let id = desk
        .start(New {
            prompt: Some(PROMPT.to_owned()),
            ..on(&laptop.node)
        })
        .unwrap()
        .thread;
    let turn = laptop.home.provider.next_turn();
    let Invitation { url, .. } = desk.ask(&Request::Invite {});

    let browser = Browser::start();
    let page = browser.open(&url.unwrap(), Screen::Phone);
    page.wait_for_text("one of your devices");
    assert_eq!(page.eval("location.hash"), "");
    page.click("Connect");
    page.wait_for_text(PROMPT);
    let phone = desk.wait_for("the phone", |desk| {
        let nodes: Vec<NodeInfo> = desk.ask(&Request::ListNodes {});
        nodes
            .into_iter()
            .find(|node| node.client_only && node.online)
    });
    assert_eq!(phone.name, PHONE);
    // Nothing runs there, so nobody is offered to run something there.
    let route = Request::RouteMessage {
        message: Box::default(),
    };
    let Route { machines, .. } = desk.ask(&route);
    assert_eq!(machines.len(), 2);

    // A phone may not revoke, so it does not offer that either.
    page.click("Machines");
    page.wait_for_text("Add a device");
    page.wait_until("document.querySelectorAll('.rows li').length > 1");
    let revokes = page
        .eval("[...document.querySelectorAll('button')].some((it) => it.innerText === 'Revoke')");
    assert_eq!(revokes, false);
    page.click("Threads");

    page.click(PROMPT);
    turn.call("bash", &json!({ "command": "true" }));
    page.wait_for_text("Permission");
    page.picture("permission-phone");
    let mut near = laptop.follow(&laptop.node, &id, "laptop");
    near.wait_method(PERMISSION);
    page.click("Allow");
    let (_, answered) = near.wait_method(ANSWERED);
    assert_eq!(answered["client"], PHONE);
    laptop.home.provider.next_turn().finish(ANSWER);
    page.wait_for_text(ANSWER);

    // The phone brought the directory along, and another machine answers in place of the first.
    let Machine {
        home: desk_home,
        host,
        cli,
        ..
    } = desk;
    drop(cli);
    host.stop();
    laptop.wait_for("the phone to come here", |laptop| {
        let nodes: Vec<NodeInfo> = laptop.ask(&Request::ListNodes {});
        nodes
            .into_iter()
            .find(|node| node.id == phone.id && node.online)
    });
    page.wait_until_gone(NOT_CONNECTED);
    page.wait_until("document.querySelector('.composer') !== null");
    send(&page, "still there?");
    let turn = laptop.home.provider.next_turn();
    assert!(turn.request.contains("still there?"));
    turn.finish("yes, still here");
    page.wait_for_text("yes, still here");
    assert_quiet_but_for_the_link(&page);

    laptop.ask::<Value>(&Request::RevokeNode {
        node: phone.id,
        keep_nodes: Vec::new(),
        decline_revocations: Vec::new(),
    });
    page.wait_for_text(REVOKED);
    page.reload();
    page.wait_for_text(REVOKED);
    page.picture("revoked-phone");
    drop(browser);
    drop(desk_home);
    laptop.stop();
}

/// A browser logs a connection that broke as an error, which the page cannot prevent.
fn assert_quiet_but_for_the_link(page: &Page) {
    let mut others = page.complaints();
    others.retain(|complaint| !complaint.contains("WebSocket") && !complaint.contains("ERR_"));
    assert_eq!(others, Vec::<String>::new());
}

struct Tab {
    page: Page,
    _browser: Browser,
}

impl Client for Tab {
    fn send(&mut self, text: &str) {
        self.page.click("Message");
        self.page
            .eval("document.querySelector('.composer textarea').select()");
        self.page.write(text);
        self.page.click("Send");
    }

    fn wait_listed(&mut self, text: &str, words: &str) {
        self.page.wait_until(&format!(
            "[...document.querySelectorAll('.queue li')].some((it) => it.innerText.includes({}) && it.innerText.includes({}))",
            json!(text),
            json!(words)
        ));
    }

    fn wait_gone(&mut self, text: &str) {
        self.page.wait_until(&format!(
            "![...document.querySelectorAll('.queue li')].some((it) => it.innerText.includes({}))",
            json!(text)
        ));
    }

    fn delete(&mut self, text: &str) {
        self.page.picture("queue");
        self.page.click(&format!("Delete: {text}"));
    }

    fn edit(&mut self, text: &str) {
        self.page.click(&format!("Edit: {text}"));
        self.page.wait_until(&format!(
            "document.querySelector('.composer textarea').value === {}",
            json!(text)
        ));
    }
}

#[test]
fn waiting_messages() {
    let (home, discovery) = waiting::home();
    waiting::scenario(Machine::with(home), &discovery, |desk, _| {
        let browser = Browser::start();
        let page = desk.browse(&browser, Screen::Phone);
        page.click(PROMPT);
        page.wait_until("document.querySelector('.composer') !== null");
        page.wait_for_text(WORKING);
        Tab {
            page,
            _browser: browser,
        }
    });
}
