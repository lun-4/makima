//! A headless browser, driven over its own protocol, for tests that look at the web client. Nothing
//! is downloaded for it: it has to be installed.

use std::env;
use std::fs;
use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use async_tungstenite::tungstenite::Message;
use async_tungstenite::{WebSocketReceiver, WebSocketSender, client_async};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use futures_lite::StreamExt;
use serde_json::{Value, json};
use smol::net::TcpStream;
use tempfile::TempDir;

/// Names the program, when it is none of [`NAMES`] in `PATH`.
const BROWSER_ENV: &str = "MAKIMA_TEST_BROWSER";
const NAMES: [&str; 5] = [
    "chrome-headless-shell",
    "chromium",
    "chromium-browser",
    "google-chrome-stable",
    "google-chrome",
];
/// On macOS programs are not in `PATH`.
const MAC_CHROME: &str = "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome";
const NO_BROWSER: &str = "the tests of ukai's web client need a Chromium or Chrome, 120 or newer: install \
    one, or name the program in MAKIMA_TEST_BROWSER. To leave these tests out, run nextest with \
    -E 'not test(/::web::/)'";
const PORT_FILE: &str = "DevToolsActivePort";
const HANG_GUARD: Duration = Duration::from_secs(60);
const POLL: Duration = Duration::from_millis(20);
/// Where a run leaves pictures of its pages, if it is to.
const PICTURES_ENV: &str = "MAKIMA_TEST_PICTURES";
/// What the browser answers an evaluation that the page left for another document.
const NAVIGATED: [&str; 2] = [
    "Inspected target navigated or closed",
    "Execution context was destroyed",
];
const TEXT: &str = "document.body ? document.body.innerText : ''";

#[derive(Clone, Copy, Debug)]
pub enum Screen {
    Desktop,
    Phone,
    /// A window with little height, as a browser of a phone on its side has.
    Low,
}

fn program() -> PathBuf {
    if let Some(named) = env::var_os(BROWSER_ENV) {
        return named.into();
    }
    let path = env::var_os("PATH").unwrap_or_default();
    let found = env::split_paths(&path)
        .flat_map(|dir| NAMES.map(|name| dir.join(name)))
        .chain([PathBuf::from(MAC_CHROME)])
        .find(|program| program.is_file());
    found.unwrap_or_else(|| panic!("{NO_BROWSER}"))
}

/// Ends with everything in it when it is dropped.
pub struct Browser {
    process: Child,
    port: u16,
    path: String,
    _profile: TempDir,
}

impl Drop for Browser {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

impl Browser {
    pub fn start() -> Self {
        ukai_web::check_whole().unwrap();
        let program = program();
        let profile = tempfile::tempdir().unwrap();
        let mut process = Command::new(&program)
            .args([
                "--headless",
                "--no-sandbox",
                "--disable-gpu",
                "--no-first-run",
            ])
            .args([
                "--remote-debugging-port=0",
                "--disable-background-networking",
            ])
            // Tests never use the internet, whatever a page asks for.
            .arg("--host-resolver-rules=MAP * ~NOTFOUND, EXCLUDE 127.0.0.1, EXCLUDE localhost")
            .arg(format!("--user-data-dir={}", profile.path().display()))
            .arg("about:blank")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap_or_else(|error| panic!("{}: {error}. {NO_BROWSER}", program.display()));
        let file = profile.path().join(PORT_FILE);
        let deadline = Instant::now() + HANG_GUARD;
        let (port, path) = loop {
            let text = fs::read_to_string(&file).unwrap_or_default();
            if let Some((port, path)) = text.split_once('\n')
                && path.starts_with('/')
            {
                break (port.parse().unwrap(), path.trim().to_owned());
            }
            if let Some(status) = process.try_wait().unwrap() {
                panic!("{} ended with {status}", program.display());
            }
            assert!(Instant::now() < deadline, "the browser does not start");
            thread::sleep(POLL);
        };
        Self {
            process,
            port,
            path,
            _profile: profile,
        }
    }

    /// A page of its own on `url`. Pages of one browser share what they store.
    pub fn open(&self, url: &str, screen: Screen) -> Page {
        let address = format!("ws://127.0.0.1:{}{}", self.port, self.path);
        let (sender, receiver) = smol::block_on(async {
            let stream = TcpStream::connect((Ipv4Addr::LOCALHOST, self.port))
                .await
                .unwrap();
            client_async(address, stream).await.unwrap().0.split()
        });
        let wire = Arc::new(Wire {
            sender: smol::lock::Mutex::new(sender),
            answers: Mutex::default(),
            complaints: Mutex::default(),
            last_id: AtomicU64::new(0),
            documents: AtomicU64::new(0),
        });
        let hears = Arc::clone(&wire);
        thread::spawn(move || smol::block_on(hears.hear(receiver)));
        let mut page = Page {
            wire,
            session: None,
        };
        let target = page.call("Target.createTarget", &json!({ "url": "about:blank" }));
        let attach = json!({ "targetId": target["targetId"], "flatten": true });
        let attached = page.call("Target.attachToTarget", &attach);
        page.session = Some(attached["sessionId"].as_str().unwrap().to_owned());
        for domain in ["Page", "Runtime", "Log", "DOM"] {
            page.call(&format!("{domain}.enable"), &json!({}));
        }
        let (width, height, mobile) = match screen {
            Screen::Desktop => (1280, 800, false),
            Screen::Phone => (390, 844, true),
            Screen::Low => (844, 390, false),
        };
        let metrics = json!({
            "width": width, "height": height, "mobile": mobile,
            "deviceScaleFactor": if mobile { 2 } else { 1 },
        });
        page.call("Emulation.setDeviceMetricsOverride", &metrics);
        if mobile {
            let touch = json!({ "enabled": true, "maxTouchPoints": 5 });
            page.call("Emulation.setTouchEmulationEnabled", &touch);
        }
        page.loads_anew(|| {
            page.call("Page.navigate", &json!({ "url": url }));
        });
        page
    }
}

struct Wire {
    sender: smol::lock::Mutex<WebSocketSender<TcpStream>>,
    answers: Mutex<Vec<(u64, flume::Sender<Value>)>>,
    /// Errors of the page and what its policy blocked.
    complaints: Mutex<Vec<String>>,
    last_id: AtomicU64,
    /// How many documents the page had.
    documents: AtomicU64,
}

impl Wire {
    async fn hear(&self, mut receiver: WebSocketReceiver<TcpStream>) {
        while let Some(Ok(message)) = receiver.next().await {
            let Message::Text(text) = message else {
                continue;
            };
            let message: Value = serde_json::from_str(&text).unwrap();
            if let Some(id) = message["id"].as_u64() {
                let mut answers = self.answers.lock().unwrap();
                if let Some(at) = answers.iter().position(|(waits, _)| *waits == id) {
                    let _ = answers.swap_remove(at).1.send(message);
                }
                continue;
            }
            let params = &message["params"];
            if message["method"] == "Page.frameNavigated" && params["frame"]["parentId"].is_null() {
                self.documents.fetch_add(1, Ordering::AcqRel);
            }
            let complaint = match message["method"].as_str() {
                Some("Runtime.exceptionThrown") => Some(params["exceptionDetails"].to_string()),
                Some("Log.entryAdded") if params["entry"]["level"] == "error" => {
                    Some(params["entry"].to_string())
                }
                _ => None,
            };
            self.complaints.lock().unwrap().extend(complaint);
        }
        self.answers.lock().unwrap().clear();
    }
}

pub struct Page {
    wire: Arc<Wire>,
    session: Option<String>,
}

impl Page {
    fn call(&self, method: &str, params: &Value) -> Value {
        self.try_call(method, params)
            .unwrap_or_else(|error| panic!("{method}: {error}"))
    }

    fn try_call(&self, method: &str, params: &Value) -> Result<Value, Value> {
        let id = self.wire.last_id.fetch_add(1, Ordering::Relaxed) + 1;
        let (tell, answer) = flume::bounded(1);
        self.wire.answers.lock().unwrap().push((id, tell));
        let mut message = json!({ "id": id, "method": method, "params": params });
        if let Some(session) = &self.session {
            message["sessionId"] = json!(session);
        }
        smol::block_on(async {
            let mut sender = self.wire.sender.lock().await;
            sender
                .send(Message::Text(message.to_string().into()))
                .await
                .unwrap();
        });
        let mut answer = answer
            .recv_timeout(HANG_GUARD)
            .unwrap_or_else(|error| panic!("the browser does not answer {method}: {error}"));
        match answer["error"].take() {
            Value::Null => Ok(answer["result"].take()),
            error => Err(error),
        }
    }

    fn evaluate(&self, expression: &str) -> Result<Value, Value> {
        let params =
            json!({ "expression": expression, "awaitPromise": true, "returnByValue": true });
        let mut result = self.try_call("Runtime.evaluate", &params)?;
        let thrown = &result["exceptionDetails"];
        assert!(thrown.is_null(), "{expression}: {thrown}");
        Ok(result["result"]["value"].take())
    }

    /// What an expression comes to, once a promise is settled. An exception fails the test.
    pub fn eval(&self, expression: &str) -> Value {
        self.evaluate(expression)
            .unwrap_or_else(|error| panic!("Runtime.evaluate: {error}"))
    }

    /// As [`Page::eval`], or nothing while the page goes to another document, as a reload does.
    fn eval_settled(&self, expression: &str) -> Option<Value> {
        let error = match self.evaluate(expression) {
            Ok(value) => return Some(value),
            Err(error) => error,
        };
        let message = error["message"].as_str().unwrap_or_default();
        let navigated = NAVIGATED.iter().any(|it| message.starts_with(it));
        assert!(navigated, "Runtime.evaluate: {error}");
        None
    }

    pub fn text(&self) -> String {
        self.eval(TEXT).as_str().unwrap_or_default().to_owned()
    }

    fn text_settled(&self) -> Option<String> {
        let text = self.eval_settled(TEXT)?;
        Some(text.as_str().unwrap_or_default().to_owned())
    }

    fn wait<T>(&self, what: &str, mut check: impl FnMut() -> Option<T>) -> T {
        let deadline = Instant::now() + HANG_GUARD;
        loop {
            if let Some(found) = check() {
                return found;
            }
            if Instant::now() > deadline {
                self.picture("failed");
                panic!(
                    "still waiting for {what} in\n{}\nit complained of {:?}",
                    self.text(),
                    self.complaints()
                );
            }
            thread::sleep(POLL);
        }
    }

    pub fn wait_for_text(&self, text: &str) {
        self.wait(text, || self.text_settled()?.contains(text).then_some(()));
    }

    pub fn wait_until_gone(&self, text: &str) {
        let what = format!("'{text}' to go");
        self.wait(&what, || {
            (!self.text_settled()?.contains(text)).then_some(())
        });
    }

    pub fn wait_until(&self, expression: &str) {
        self.wait(expression, || {
            (self.eval_settled(expression)? == true).then_some(())
        });
    }

    /// Clicks, as with a mouse, on the control that is called `name`, or whose name begins so. The
    /// page may move under the mouse, as when a bar comes in, so it tries until the control got it.
    pub fn click(&self, name: &str) {
        let find = format!(
            "(() => {{
                const name = {};
                const all = [...document.querySelectorAll('button, input, textarea, a, summary, [data-row]')];
                const called = (it) => it.getAttribute('aria-label') ?? it.innerText ?? '';
                const seen = all.filter((it) => !it.matches(':disabled') && it.getClientRects().length);
                const it = seen.findLast((it) => called(it).trim() === name)
                    ?? seen.findLast((it) => called(it).trim().startsWith(name));
                if (!it) return null;
                it.scrollIntoView({{ block: 'nearest' }});
                window.gotClick = false;
                it.addEventListener('click', () => {{ window.gotClick = true; }}, {{ once: true, capture: true }});
                const box = it.getBoundingClientRect();
                return [box.x + box.width / 2, box.y + box.height / 2];
            }})()",
            json!(name)
        );
        self.wait(name, || {
            let at = Some(self.eval(&find)).filter(|at| !at.is_null())?;
            for kind in ["mousePressed", "mouseReleased"] {
                let event = json!({ "type": kind, "x": at[0], "y": at[1], "button": "left", "clickCount": 1 });
                self.call("Input.dispatchMouseEvent", &event);
            }
            // A click that opened another page has nothing to tell here.
            let missed = self.eval("window.gotClick") == false;
            if missed {
                eprintln!("the page moved under a click on {name}");
            }
            (!missed).then_some(())
        });
    }

    /// Types where the focus is.
    pub fn write(&self, text: &str) {
        self.call("Input.insertText", &json!({ "text": text }));
    }

    /// Presses a key by its name in the DOM, such as `Enter` or `q`.
    pub fn press(&self, key: &str) {
        let code = match key {
            "Enter" => 13,
            "Escape" => 27,
            "ArrowDown" => 40,
            "ArrowUp" => 38,
            "Tab" => 9,
            letter => u32::from(letter.to_ascii_uppercase().as_bytes()[0]),
        };
        let mut event = json!({
            "type": "keyDown", "key": key, "windowsVirtualKeyCode": code, "nativeVirtualKeyCode": code,
        });
        if key.chars().count() == 1 {
            event["text"] = json!(key);
        } else if key == "Enter" {
            event["text"] = json!("\r");
        } else {
            // Without a text, only this one does what the browser does by itself.
            event["type"] = json!("rawKeyDown");
        }
        self.call("Input.dispatchKeyEvent", &event);
        event["type"] = json!("keyUp");
        self.call("Input.dispatchKeyEvent", &event);
    }

    /// Gives files to the hidden field behind a button.
    pub fn attach(&self, file: &Path) {
        let document = self.call("DOM.getDocument", &json!({}));
        let query = json!({ "nodeId": document["root"]["nodeId"], "selector": "input[type=file]" });
        let field = self.call("DOM.querySelector", &query);
        let files = json!({ "nodeId": field["nodeId"], "files": [file.to_str().unwrap()] });
        self.call("DOM.setFileInputFiles", &files);
    }

    /// The file chooser that the page opens shows no dialog, and stays open until files are given
    /// with [`Self::attach`].
    pub fn intercept_file_chooser(&self) {
        self.call(
            "Page.setInterceptFileChooserDialog",
            &json!({ "enabled": true }),
        );
    }

    pub fn reload(&self) {
        self.loads_anew(|| {
            self.call("Page.reload", &json!({}));
        });
    }

    /// Runs `expression`, after which the page loads anew.
    pub fn eval_and_load(&self, expression: &str) {
        self.loads_anew(|| {
            self.eval(expression);
        });
    }

    /// Waits until `navigate` brought another document. What is asked of a page while it goes
    /// gets no answer.
    fn loads_anew(&self, navigate: impl FnOnce()) {
        let before = self.wire.documents.load(Ordering::Acquire);
        navigate();
        self.wait("another document", || {
            (self.wire.documents.load(Ordering::Acquire) > before).then_some(())
        });
    }

    pub fn complaints(&self) -> Vec<String> {
        self.wire.complaints.lock().unwrap().clone()
    }

    /// Keeps a picture of the page, when somebody wants to look at them.
    pub fn picture(&self, name: &str) {
        let Some(dir) = env::var_os(PICTURES_ENV) else {
            return;
        };
        let taken = self.call("Page.captureScreenshot", &json!({ "format": "png" }));
        let path = Path::new(&dir).join(format!("{name}.png"));
        let bytes = STANDARD.decode(taken["data"].as_str().unwrap()).unwrap();
        let saved = fs::write(&path, bytes);
        if let Err(error) = saved {
            eprintln!("{} not saved: {error}", path.display());
        }
    }
}
