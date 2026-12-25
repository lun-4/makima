use std::io;
use std::iter;
use std::process::Stdio;
use std::thread;

use crossterm::event::{KeyCode, KeyEvent};
use makima_config::env::ClientEnv;
use ratatui::Frame;
use ratatui::layout::{Position, Rect};
use ratatui::style::Style;
use ratatui::text::{Line, Span};
use ratatui::widgets::Wrap;

use makima_lua::{
    LoginNews, LoginNotice, LoginOption, LoginPrompt, LoginTalk, SessionClient, WindowKind,
    WindowSize,
};
use makima_providers::ModelId;

use crate::click::{ClickTarget, HitTarget, PickerId};
use crate::components::Overlay;
use crate::components::list_picker::{ListPicker, PickerAction, PickerItem};
use crate::components::list_view::SearchLine;
use crate::components::modal::Modal;
use crate::components::picker::{Picker, PickerList};
use crate::repaint::Dirty;
use crate::text_buffer::TextBuffer;
use crate::theme;

const TITLE: &str = " Login ";
const WAITING_MESSAGE: &str = "Waiting... (Esc to cancel)";
const SECRET_MASK: &str = "*";
const NO_WORKER: &str = "Error: the session is not there yet";

struct ChoiceItem(LoginOption);

impl PickerItem for ChoiceItem {
    fn label(&self) -> &str {
        &self.0.label
    }

    fn section(&self) -> Option<&str> {
        self.0.section.as_deref()
    }

    fn detail(&self) -> Option<&str> {
        self.0.detail.as_deref()
    }
}

/// A login that runs. Dropping it cancels the login.
trait RunningLogin: Send {
    fn try_next(&self) -> Result<LoginNews, flume::TryRecvError>;
    fn answer(&self, question: u64, answer: String);
}

impl RunningLogin for LoginTalk {
    fn try_next(&self) -> Result<LoginNews, flume::TryRecvError> {
        self.try_next()
    }

    fn answer(&self, question: u64, answer: String) {
        self.answer(question, answer);
    }
}

const BROWSER_ENV: &str = "BROWSER";

type Begin = Box<dyn Fn() -> Box<dyn RunningLogin> + Send>;

enum Step {
    Closed,
    /// The worker is busy.
    Waiting,
    Choice {
        picker: Box<ListPicker<ChoiceItem>>,
        question: u64,
    },
    Input {
        input: TextBuffer,
        prompt: String,
        secret: bool,
        question: u64,
    },
    Done {
        message: String,
    },
}

enum StepAction {
    None,
    Wait,
    Close,
}

type Browser = Box<dyn Fn(&str) -> io::Result<()> + Send>;

pub struct LoginPicker {
    step: Step,
    begin: Option<Begin>,
    login: Option<Box<dyn RunningLogin>>,
    /// Notices from the provider's login, shown until the picker closes.
    notes: Vec<String>,
    /// Opens a URL in the user's browser; tests swap in one that records it.
    browser: Browser,
    /// Where the last frame drew the text input, for caret clicks.
    input_area: Rect,
}

/// In the browser of the user, which may only be named in a `.env` file.
pub(crate) fn browse(env: &ClientEnv, url: &str) -> io::Result<()> {
    match env.unset_in_process(BROWSER_ENV) {
        Some(browser) => open_in(browser, url),
        None => open_in_browser(url),
    }
}

fn open_in_browser(url: &str) -> io::Result<()> {
    open::that_detached(url)
}

/// As [`open_in_browser`], for a browser that only a `.env` file names.
fn open_in(browser: &str, url: &str) -> io::Result<()> {
    let mut failure = io::ErrorKind::NotFound.into();
    for mut opener in open::commands(url) {
        opener
            .env(BROWSER_ENV, browser)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        match opener.spawn() {
            Ok(mut child) => {
                thread::spawn(move || child.wait());
                return Ok(());
            }
            Err(error) => failure = error,
        }
    }
    Err(failure)
}

impl LoginPicker {
    fn open_browser(&self, url: &str) {
        if let Err(error) = (self.browser)(url) {
            tracing::warn!(%error, url, "failed to open browser");
        }
    }

    pub fn new() -> Self {
        Self {
            step: Step::Closed,
            begin: None,
            login: None,
            notes: Vec::new(),
            browser: Box::new(open_in_browser),
            input_area: Rect::default(),
        }
    }

    /// Takes the browser of the user from what the worker read.
    pub(crate) fn use_browser_of(&mut self, env: &ClientEnv) {
        if let Some(browser) = env.unset_in_process(BROWSER_ENV) {
            let browser = browser.to_owned();
            self.browser = Box::new(move |url| open_in(&browser, url));
        }
    }

    pub(crate) fn connect(&mut self, worker: SessionClient) {
        self.begin = Some(Box::new(move || Box::new(worker.start_login())));
    }

    /// Has the worker start a login; its questions arrive through `poll`.
    pub fn open(&mut self) {
        self.notes.clear();
        self.login = self.begin.as_ref().map(|begin| begin());
        self.step = match self.login {
            Some(_) => Step::Waiting,
            None => Step::Done {
                message: NO_WORKER.into(),
            },
        };
    }

    fn answer(&self, question: u64, answer: String) {
        if let Some(login) = &self.login {
            login.answer(question, answer);
        }
    }

    pub fn poll(&mut self) -> (Dirty, Option<LoginPickerAction>) {
        let mut dirty = Dirty::NO;
        let mut action = None;
        while let Some(news) = self.next_news() {
            dirty = Dirty::YES;
            action = self.handle_news(news).or(action);
        }
        (dirty, action)
    }

    #[cfg(test)]
    pub(crate) fn hear_for_test(&mut self, news: LoginNews) {
        let _ = self.handle_news(news);
    }

    fn next_news(&mut self) -> Option<LoginNews> {
        match self.login.as_ref()?.try_next() {
            Ok(news) => Some(news),
            Err(flume::TryRecvError::Empty) => None,
            Err(flume::TryRecvError::Disconnected) => {
                self.login = None;
                // After its last news a login has nothing more to say.
                (!matches!(self.step, Step::Done { .. })).then_some(LoginNews::Cancelled)
            }
        }
    }

    fn handle_news(&mut self, news: LoginNews) -> Option<LoginPickerAction> {
        match news {
            LoginNews::Asked { question, prompt } => {
                self.step = match prompt {
                    LoginPrompt::Input {
                        prompt,
                        secret,
                        default,
                    } => Step::Input {
                        input: TextBuffer::new(default.unwrap_or_default()),
                        prompt,
                        secret,
                        question,
                    },
                    LoginPrompt::Choice { prompt, options } => {
                        let mut picker = ListPicker::new().with_picker(PickerId::Login);
                        if !self.notes.is_empty() {
                            picker = picker.with_footer_line(Line::from(self.notes.join(" · ")));
                        }
                        picker.open(
                            options.into_iter().map(ChoiceItem).collect(),
                            format!(" {prompt} "),
                        );
                        Step::Choice {
                            picker: Box::new(picker),
                            question,
                        }
                    }
                };
                None
            }
            LoginNews::Told { notice } => {
                self.notes.push(match notice {
                    LoginNotice::Instructions { text } => text,
                    LoginNotice::DeviceCode { url, code } => {
                        format!("Open {url} and enter code {code}")
                    }
                    LoginNotice::OpenBrowser { url } => {
                        self.open_browser(&url);
                        format!("Opening {url}")
                    }
                });
                None
            }
            LoginNews::Done {
                provider,
                display_name,
                model,
            } => {
                self.step = Step::Done {
                    message: format!("Authenticated: {display_name}"),
                };
                Some(match model {
                    Some(model) => LoginPickerAction::Authenticated { model },
                    None => LoginPickerAction::Configured { slug: provider },
                })
            }
            LoginNews::Cancelled => Some(self.transition(StepAction::Close)),
            LoginNews::Failed { message } => {
                self.step = Step::Done {
                    message: format!("Error: {message}"),
                };
                Some(LoginPickerAction::Consumed)
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn wait_for_test(&mut self) {
        self.step = Step::Waiting;
    }

    pub fn handle_key(&mut self, key: KeyEvent) -> LoginPickerAction {
        let (action, answer) = self.step_key(key);
        if let Some((question, answer)) = answer {
            self.answer(question, answer);
        }
        self.transition(action)
    }

    /// What {key} leads to, and what it answers.
    fn step_key(&mut self, key: KeyEvent) -> (StepAction, Option<(u64, String)>) {
        let action = match &mut self.step {
            Step::Closed => StepAction::None,
            Step::Waiting if key.code == KeyCode::Esc => StepAction::Close,
            Step::Waiting => StepAction::None,
            Step::Choice { picker, question } => match picker.handle_key(key) {
                PickerAction::Select(item) => {
                    return (StepAction::Wait, Some((*question, item.0.id)));
                }
                PickerAction::Close => StepAction::Close,
                PickerAction::Consumed | PickerAction::Toggle(..) | PickerAction::Delete(..) => {
                    StepAction::None
                }
            },
            Step::Input {
                input, question, ..
            } => match key.code {
                KeyCode::Enter => {
                    let answer = input.value().trim().to_owned();
                    return (StepAction::Wait, Some((*question, answer)));
                }
                KeyCode::Esc => StepAction::Close,
                _ => {
                    input.handle_key(key);
                    StepAction::None
                }
            },
            Step::Done { .. } if matches!(key.code, KeyCode::Enter | KeyCode::Esc) => {
                StepAction::Close
            }
            Step::Done { .. } => StepAction::None,
        };
        (action, None)
    }

    fn transition(&mut self, action: StepAction) -> LoginPickerAction {
        match action {
            StepAction::None => LoginPickerAction::Consumed,
            StepAction::Wait => {
                self.step = Step::Waiting;
                LoginPickerAction::Consumed
            }
            StepAction::Close => {
                self.close();
                LoginPickerAction::Close
            }
        }
    }

    fn choice_picker(&self) -> Option<&ListPicker<ChoiceItem>> {
        match &self.step {
            Step::Choice { picker, .. } => Some(picker),
            _ => None,
        }
    }

    fn choice_picker_mut(&mut self) -> Option<&mut ListPicker<ChoiceItem>> {
        match &mut self.step {
            Step::Choice { picker, .. } => Some(picker),
            _ => None,
        }
    }
}

impl Overlay for LoginPicker {
    fn is_open(&self) -> bool {
        !matches!(self.step, Step::Closed)
    }

    fn close(&mut self) {
        self.login = None;
        self.step = Step::Closed;
    }
}

impl Picker for LoginPicker {
    fn list(&self) -> Option<&dyn PickerList> {
        self.choice_picker().map(|picker| picker as &dyn PickerList)
    }

    fn list_mut(&mut self) -> Option<&mut dyn PickerList> {
        self.choice_picker_mut()
            .map(|picker| picker as &mut dyn PickerList)
    }

    fn view(&mut self, frame: &mut Frame, area: Rect) -> Rect {
        self.input_area = Rect::default();
        match &mut self.step {
            Step::Closed => Rect::default(),
            Step::Choice { picker, .. } => picker.view(frame, area),
            Step::Waiting => {
                let lines = note_lines(&self.notes)
                    .chain(iter::once(placeholder_line(WAITING_MESSAGE)))
                    .collect();
                notes_modal(frame, area, lines).0
            }
            Step::Input {
                input,
                prompt,
                secret,
                ..
            } => {
                let above: Vec<_> = note_lines(&self.notes)
                    .chain(iter::once(placeholder_line(prompt)))
                    .collect();
                let lines = above
                    .iter()
                    .cloned()
                    .chain(iter::once(input_line_with_cursor(input, *secret)))
                    .collect();
                let (popup, inner, scroll) = notes_modal(frame, area, lines);
                let row = crate::wrap::total_rows(&above, inner.width).saturating_sub(scroll);
                if let Ok(row) = u16::try_from(row)
                    && row < inner.height
                {
                    self.input_area = Rect::new(inner.x, inner.y + row, inner.width, 1);
                }
                popup
            }
            Step::Done { message } => {
                let lines = note_lines(&self.notes)
                    .chain(iter::once(Line::from(message.clone())))
                    .collect();
                notes_modal(frame, area, lines).0
            }
        }
    }

    fn handle_paste(&mut self, text: &str) -> bool {
        match &mut self.step {
            Step::Closed => false,
            Step::Choice { picker, .. } => picker.handle_paste(text),
            Step::Input { input, .. } => {
                input.insert_text(text);
                true
            }
            Step::Waiting | Step::Done { .. } => true,
        }
    }

    fn hits(&self) -> Vec<HitTarget> {
        match &self.step {
            Step::Choice { picker, .. } => picker.hits(),
            Step::Input { .. } => vec![HitTarget {
                rect: self.input_area,
                target: ClickTarget::PickerInput(PickerId::Login),
            }],
            _ => Vec::new(),
        }
    }

    fn click_input(&mut self, pos: Position) -> bool {
        let area = self.input_area;
        match &mut self.step {
            Step::Choice { picker, .. } => picker.click_input(pos),
            Step::Input { input, .. } => SearchLine::chevron().click(input, area, pos),
            _ => false,
        }
    }
}

fn note_lines(notes: &[String]) -> impl Iterator<Item = Line<'static>> + '_ {
    notes
        .iter()
        .flat_map(|note| note.lines())
        .map(|line| Line::from(line.to_owned()))
}

fn placeholder_line(text: &str) -> Line<'static> {
    Line::from(Span::styled(
        text.to_owned(),
        theme::current().input_placeholder,
    ))
}

/// Returns the popup, the area its lines are drawn in, and how many wrapped
/// rows scrolled off the top. Lines that do not fit scroll off the top, so
/// the last line, where an input or the outcome sits, always shows. Wrapping
/// keeps leading spaces so the rows drawn match the rows measured.
fn notes_modal(frame: &mut Frame, area: Rect, lines: Vec<Line<'static>>) -> (Rect, Rect, u32) {
    let modal = Modal {
        title: TITLE,
        size: &mut WindowSize::new(WindowKind::Dialog),
    };
    let rows = crate::wrap::total_rows(&lines, Modal::inner_width(area));
    let (popup, inner) = modal.render(frame, area, rows);
    let scroll = rows.saturating_sub(u32::from(inner.height));
    let (visible, skip) = crate::wrap::window(&lines, inner.width, scroll, inner.height);
    frame.render_widget(
        ratatui::widgets::Paragraph::new(visible.to_vec())
            .style(Style::new().bg(theme::current().background))
            .wrap(Wrap { trim: false })
            .scroll((skip, 0)),
        inner,
    );
    (popup, inner, scroll)
}

fn input_line_with_cursor(input: &TextBuffer, secret: bool) -> Line<'static> {
    let value = match secret {
        true => SECRET_MASK.repeat(input.value().chars().count()),
        false => input.value(),
    };
    SearchLine::chevron().line(&value, input.x())
}

pub enum LoginPickerAction {
    Consumed,
    Close,
    Authenticated { model: ModelId },
    Configured { slug: String },
}

#[cfg(test)]
mod tests {
    use crate::BUNDLE;
    use makima_lua::test_support::PluginHostTestExt;
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use crossterm::event::KeyModifiers;
    use makima_agent::tools::ToolRegistry;
    use makima_config::locations::PROVIDERS_FILE;
    use makima_config::providers::ProvidersConfig;
    use makima_lua::PluginHost;
    use makima_lua::session_login::{LoginSetup, OpenLogin};
    use makima_lua::test_support::InMemoryFs;
    use makima_lua::ui_sink::HostUi;
    use makima_providers::ModelTiers;
    use makima_storage::StateDir;
    use makima_storage::auth::load_credentials;
    use makima_storage::model::read_model;
    use serde_json::json;
    use tempfile::TempDir;
    use test_case::test_case;

    use super::*;
    use crate::components::key;

    const PROVIDER: &str = "deepseek";
    const DISPLAY_NAME: &str = "Fake DeepSeek";
    const DEFAULT_URL: &str = "http://localhost:8080";
    const ANSWERED_URL: &str = "http://example.test";
    const URL_PROMPT: &str = "Host URL";
    const KEY_PROMPT: &str = "API key";
    const KEY: &str = "sk-from-tui";
    const MODEL: &str = "fake-2";
    /// Only guards against hangs; generous so a loaded runner cannot trip it.
    const BOUND: Duration = Duration::from_secs(30);
    const BROWSER_PROVIDER: &str = "browser-login";
    const BROWSER_URL: &str = "https://keys.example.test/new";
    const BROWSER_KEY: &str = "sk-from-browser";

    const SOURCE: &str = r#"
        makima.api.register_provider({
            id = "deepseek",
            display_name = "Fake DeepSeek",
            models = { { id = "fake-1", tier = "strong" } },
            prepare = function() return {} end,
            config = {
                { key = "base_url", prompt = "Host URL", default = "http://localhost:8080", optional = true },
            },
            auth = {
                { id = "api_key", label = "API key", login = function(ctx, ui, config)
                    local key, err = ui:input("API key", true)
                    if not key then return nil, err end
                    assert(ctx.credentials:write({ api_key = key, host = config.base_url }))
                    return { model = "fake-2" }
                end },
            },
        })
        makima.api.register_provider({
            id = "browser-login",
            display_name = "Browser Login",
            prepare = function() return {} end,
            auth = {
                { id = "browser", label = "Browser", login = function(ctx, ui)
                    assert(ui:open_browser("https://keys.example.test/new"))
                    assert(ctx.credentials:write({ api_key = "sk-from-browser" }))
                    return true
                end },
            },
        })
    "#;

    /// The worker's side, without a session around it.
    struct LocalLogin {
        open: OpenLogin,
        news: flume::Receiver<LoginNews>,
    }

    impl RunningLogin for LocalLogin {
        fn try_next(&self) -> Result<LoginNews, flume::TryRecvError> {
            self.news.try_recv()
        }

        fn answer(&self, question: u64, answer: String) {
            self.open.answer(question, answer);
        }
    }

    struct Fixture {
        _host: PluginHost,
        picker: LoginPicker,
        storage: StateDir,
        providers_file: PathBuf,
        opened: flume::Receiver<String>,
        _state: TempDir,
    }

    impl Fixture {
        fn new() -> Self {
            let state = TempDir::new().unwrap();
            makima_storage::paths::init_shared_for_test();
            let providers_file = state.path().join(PROVIDERS_FILE);
            let host = PluginHost::with_session_provider_preparer(
                BUNDLE,
                Arc::new(ToolRegistry::new()),
                Default::default(),
                true,
                Arc::new(InMemoryFs::new()),
                Some(state.path().to_path_buf()),
                None,
                HostUi::Frontend,
            )
            .unwrap();
            host.set_providers_file_for_test(providers_file.clone());
            host.load_source("fake_plugin", SOURCE).unwrap();
            let registry = host
                .provider_registry(makima_domain::Timeouts::default(), ModelTiers::default())
                .unwrap();
            let storage = StateDir::from_path(state.path().to_path_buf());
            let (opened_tx, opened) = flume::unbounded();
            Self {
                picker: LoginPicker {
                    browser: Box::new(move |url| {
                        let _ = opened_tx.send(url.to_owned());
                        Ok(())
                    }),
                    begin: Some(Box::new({
                        let (storage, providers_file) = (storage.clone(), providers_file.clone());
                        move || {
                            let setup = LoginSetup {
                                providers: Arc::clone(&registry),
                                storage: storage.clone(),
                                model_policy: Arc::default(),
                                providers_file: providers_file.clone(),
                            };
                            let (sender, news) = flume::unbounded();
                            let open = setup.begin(move |news| {
                                let _ = sender.send(news);
                            });
                            Box::new(LocalLogin { open, news })
                        }
                    })),
                    ..LoginPicker::new()
                },
                _host: host,
                providers_file,
                storage,
                opened,
                _state: state,
            }
        }

        /// Handles the login's next event, waiting a bounded time for it.
        fn next_event(&mut self) -> Option<LoginPickerAction> {
            let deadline = Instant::now() + BOUND;
            loop {
                if let Some(news) = self.picker.next_news() {
                    return self.picker.handle_news(news);
                }
                assert!(Instant::now() < deadline, "login event");
                std::thread::yield_now();
            }
        }

        fn choose(&mut self, id: &str) {
            let Step::Choice { picker, .. } = &mut self.picker.step else {
                panic!("expected a choice");
            };
            assert!(picker.select_item_by(|item| item.0.id == id));
            self.picker.handle_key(key(KeyCode::Enter));
        }

        fn input(&self) -> (String, String, bool) {
            match &self.picker.step {
                Step::Input {
                    input,
                    prompt,
                    secret,
                    ..
                } => (prompt.clone(), input.value(), *secret),
                _ => panic!("expected an input step"),
            }
        }
    }

    #[test_case(0, 0; "prefix")]
    #[test_case(3, 1; "wide_character")]
    #[test_case(20, 3; "past_end")]
    fn text_entry_click_moves_caret(column: u16, expected: usize) {
        let mut picker = LoginPicker::new();
        picker.step = Step::Input {
            input: TextBuffer::new("a界z".into()),
            prompt: KEY_PROMPT.into(),
            secret: false,
            question: 1,
        };
        let mut terminal =
            ratatui::Terminal::new(ratatui::backend::TestBackend::new(80, 24)).unwrap();
        terminal
            .draw(|frame| {
                picker.view(frame, frame.area());
            })
            .unwrap();
        let rect = picker
            .hits()
            .into_iter()
            .find(|hit| hit.target == ClickTarget::PickerInput(PickerId::Login))
            .unwrap()
            .rect;
        assert!(picker.click_input(Position::new(rect.x + column, rect.y)));
        assert!(!picker.click_input(Position::new(rect.x, rect.y - 1)));
        let Step::Input { input, .. } = &picker.step else {
            unreachable!()
        };
        assert_eq!(input.x(), expected);
        picker.close();
        assert!(!picker.click_input(Position::new(rect.x, rect.y)));
        assert!(picker.hits().is_empty());
    }

    #[test]
    fn every_login_step_is_a_new_window() {
        let mut picker = LoginPicker::new();
        let choice = |options: usize| LoginNews::Asked {
            question: 1,
            prompt: LoginPrompt::Choice {
                prompt: KEY_PROMPT.into(),
                options: vec![
                    LoginOption {
                        id: KEY.into(),
                        label: KEY.into(),
                        section: None,
                        detail: None,
                    };
                    options
                ],
            },
        };
        let mut terminal =
            ratatui::Terminal::new(ratatui::backend::TestBackend::new(140, 50)).unwrap();
        let mut height = |picker: &mut LoginPicker| {
            let mut popup = Rect::default();
            terminal
                .draw(|frame| popup = picker.view(frame, frame.area()))
                .unwrap();
            popup.height
        };
        picker.hear_for_test(choice(100));
        assert_eq!(height(&mut picker), 35);
        picker.wait_for_test();
        assert_eq!(height(&mut picker), 3);
        picker.hear_for_test(choice(2));
        assert_eq!(height(&mut picker), 20);
    }

    #[test_case(80, 24 ; "wide")]
    #[test_case(40, 12 ; "cramped")]
    fn input_stays_visible_below_wrapped_notes(width: u16, height: u16) {
        const PASTED: &str = "pasted";
        const SECOND_LINE: &str = "second line";
        let mut picker = LoginPicker::new();
        picker.notes = vec![
            format!("Opening https://auth.example.test/?{}", "q".repeat(600)),
            format!("first line\n{SECOND_LINE}"),
        ];
        picker.step = Step::Input {
            input: TextBuffer::new(PASTED.into()),
            prompt: URL_PROMPT.into(),
            secret: false,
            question: 1,
        };
        let mut terminal =
            ratatui::Terminal::new(ratatui::backend::TestBackend::new(width, height)).unwrap();
        terminal
            .draw(|frame| {
                picker.view(frame, frame.area());
            })
            .unwrap();
        let rect = picker.input_area;
        assert_ne!(rect, Rect::default());
        let buffer = terminal.backend().buffer();
        let row: String = (rect.x..rect.right())
            .map(|x| buffer[(x, rect.y)].symbol())
            .collect();
        assert!(row.contains(PASTED), "input row was {row:?}");
        assert!(crate::components::buffer_text(buffer).contains(SECOND_LINE));
    }

    #[test_case(80, 24 ; "wide")]
    #[test_case(40, 12 ; "cramped")]
    fn outcome_stays_visible_below_wrapped_notes(width: u16, height: u16) {
        const OUTCOME: &str = "Error: login expired";
        let mut picker = LoginPicker::new();
        picker.notes = vec![format!(
            "Opening https://auth.example.test/?{}",
            "q".repeat(600)
        )];
        picker.step = Step::Done {
            message: OUTCOME.into(),
        };
        let mut terminal =
            ratatui::Terminal::new(ratatui::backend::TestBackend::new(width, height)).unwrap();
        terminal
            .draw(|frame| {
                picker.view(frame, frame.area());
            })
            .unwrap();
        assert!(crate::components::buffer_text(terminal.backend().buffer()).contains(OUTCOME));
    }

    fn ctrl(c: char) -> KeyEvent {
        KeyEvent::new(KeyCode::Char(c), KeyModifiers::CONTROL)
    }

    /// The same outcome as the driver's own test: only the frontend differs.
    #[test]
    fn tui_login_matches_driver_outcome() {
        let mut fixture = Fixture::new();
        fixture.picker.open();

        assert!(fixture.next_event().is_none());
        let Step::Choice { picker, .. } = &mut fixture.picker.step else {
            panic!("expected the provider choice");
        };
        assert!(picker.select_item_by(|item| item.0.id == PROVIDER));
        fixture.picker.handle_key(key(KeyCode::Enter));

        assert!(fixture.next_event().is_none());
        assert_eq!(
            fixture.input(),
            (URL_PROMPT.into(), DEFAULT_URL.into(), false)
        );
        fixture.picker.handle_key(ctrl('a'));
        fixture.picker.handle_key(ctrl('k'));
        fixture.picker.handle_paste(ANSWERED_URL);
        fixture.picker.handle_key(key(KeyCode::Enter));

        assert!(fixture.next_event().is_none());
        assert_eq!(fixture.input(), (KEY_PROMPT.into(), String::new(), true));
        fixture.picker.handle_paste(KEY);
        fixture.picker.handle_key(key(KeyCode::Enter));

        let action = fixture.next_event();
        assert!(matches!(
            action,
            Some(LoginPickerAction::Authenticated { model }) if model == ModelId::new(PROVIDER, MODEL)
        ));
        assert!(
            matches!(&fixture.picker.step, Step::Done { message } if message.contains(DISPLAY_NAME))
        );
        assert_eq!(
            load_credentials(&fixture.storage, PROVIDER),
            Some(json!({ "api_key": KEY, "host": ANSWERED_URL }))
        );
        let section = ProvidersConfig::try_load_from(&fixture.providers_file).unwrap();
        assert_eq!(
            section.get(PROVIDER).unwrap().0["base_url"].as_str(),
            Some(ANSWERED_URL)
        );
        assert_eq!(
            read_model(&fixture.storage),
            Some(ModelId::new(PROVIDER, MODEL))
        );
    }

    #[test]
    fn login_opens_the_url_the_provider_named() {
        let mut fixture = Fixture::new();
        fixture.picker.open();
        assert!(fixture.next_event().is_none());
        fixture.choose(BROWSER_PROVIDER);

        assert!(fixture.next_event().is_none());
        assert_eq!(fixture.opened.try_recv().as_deref(), Ok(BROWSER_URL));
        assert!(
            fixture
                .picker
                .notes
                .iter()
                .any(|note| note.contains(BROWSER_URL))
        );
        assert!(matches!(
            fixture.next_event(),
            Some(LoginPickerAction::Configured { slug }) if slug == BROWSER_PROVIDER
        ));
        assert_eq!(
            load_credentials(&fixture.storage, BROWSER_PROVIDER),
            Some(json!({ "api_key": BROWSER_KEY }))
        );
    }

    #[test]
    fn escape_on_prompt_cancels_login() {
        let mut fixture = Fixture::new();
        fixture.picker.open();
        assert!(fixture.next_event().is_none());
        let Step::Choice { picker, .. } = &mut fixture.picker.step else {
            panic!("expected the provider choice");
        };
        assert!(picker.select_item_by(|item| item.0.id == PROVIDER));
        fixture.picker.handle_key(key(KeyCode::Enter));
        assert!(fixture.next_event().is_none());

        assert!(matches!(
            fixture.picker.handle_key(key(KeyCode::Esc)),
            LoginPickerAction::Close
        ));
        assert!(!fixture.picker.is_open());
        assert!(load_credentials(&fixture.storage, PROVIDER).is_none());
    }
}
