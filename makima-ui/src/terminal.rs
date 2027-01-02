use shell_words::split;
#[cfg(unix)]
use std::fs::{File, OpenOptions};
use std::io::{Write, stdout};
#[cfg(unix)]
use std::os::fd::RawFd;
#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt;
use std::panic::{self, PanicHookInfo};
use std::path::Path;
use std::process::{Command as ProcessCommand, ExitStatus, Stdio};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, ThreadId};
use std::time::{Duration, Instant};

use color_eyre::Result;
use crossterm::Command;
use crossterm::ExecutableCommand;
use crossterm::clipboard::CopyToClipboard;
use crossterm::event::{
    DisableBracketedPaste, DisableMouseCapture, EnableBracketedPaste, EnableMouseCapture,
};
#[cfg(not(windows))]
use crossterm::event::{
    DisableFocusChange, EnableFocusChange, KeyboardEnhancementFlags, PopKeyboardEnhancementFlags,
    PushKeyboardEnhancementFlags,
};
use crossterm::terminal::{self, EnterAlternateScreen, LeaveAlternateScreen};
use futures_lite::future::or;
use makima_agent::stop::StopRequest;
use makima_config::NotificationMethod;
use makima_config::env::ClientEnv;
use makima_domain::LockExt;
use smol::process::Command as AsyncCommand;
use tempfile::{Builder, TempPath};

use crate::terminal_da::Da1Feature;

const TMUX_ENV: &str = "TMUX";
const KEPT_COPY: &str = "What you wrote is in";
const FALLBACK_NOTIFICATION_MESSAGE: &str = "Makima needs attention";
const BELL_SEQUENCE: &str = "\u{7}";
/// XTPUSHTITLE saves whatever title the shell left on the window, so the
/// matching XTPOPTITLE on exit or suspend hands it back and no plugin
/// title outlives the session. Terminals without a title stack ignore both.
const PUSH_WINDOW_TITLE_SEQUENCE: &str = "\u{1b}[22;2t";
const POP_WINDOW_TITLE_SEQUENCE: &str = "\u{1b}[23;2t";
#[cfg(unix)]
const CONTROLLING_TERMINAL: &str = "/dev/tty";
/// Ends a title or an image that a forced exit cuts short. Without one it does
/// nothing.
#[cfg(unix)]
const STRING_TERMINATOR: &str = "\u{1b}\\";
/// Raw mode is already on when the tmux query runs, so a wedged tmux server
/// must not be able to hang startup with Ctrl-C disabled.
const TMUX_QUERY_TIMEOUT: Duration = Duration::from_millis(500);
/// How long an editor may take to end and restore the terminal when the UI stops.
const EDITOR_STOP_TIMEOUT: Duration = Duration::from_secs(3);
/// A signal that came with the SIGCONT of a suspended UI is seen by then.
#[cfg(unix)]
const CONTINUED_SIGNAL_WAIT: Duration = Duration::from_secs(1);

/// What the UI has changed in the terminal, so that a forced exit can tell
/// without a lock.
static HELD: AtomicU8 = AtomicU8::new(Held::Nothing as u8);

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum Held {
    /// The shell or an editor has it.
    Nothing,
    /// Only raw mode and the cursor, for the folder trust question.
    RawMode,
    Screen,
}

/// Answers whether the UI had the screen until now.
pub(crate) fn hold(held: Held) -> bool {
    HELD.swap(held as u8, Ordering::AcqRel) == Held::Screen as u8
}

/// The thread that draws, as long as there is a [`TerminalGuard`].
static DRAWS: Mutex<Option<ThreadId>> = Mutex::new(None);

type PanicHook = Box<dyn Fn(&PanicHookInfo<'_>) + Send + Sync>;

/// Whether the terminal belongs to another thread, which goes on when this one panics.
pub fn is_drawn_elsewhere() -> bool {
    let draws = *DRAWS.lock_unpoisoned();
    draws.is_some_and(|thread| thread != thread::current().id())
}

/// Runs {init}, whose panic hook gives the terminal back, and has that hook only for the thread that
/// draws. The sessions run in this process too, and the UI goes on when a tool of theirs panics.
fn with_own_panic_hook<T>(init: impl FnOnce() -> T) -> T {
    let before: Arc<dyn Fn(&PanicHookInfo<'_>) + Send + Sync> = Arc::from(panic::take_hook());
    let others = Arc::clone(&before);
    panic::set_hook(Box::new(move |info| before(info)));
    let done = init();
    let gives_back: PanicHook = panic::take_hook();
    panic::set_hook(Box::new(move |info| match is_drawn_elsewhere() {
        true => others(info),
        false => gives_back(info),
    }));
    done
}

pub struct TerminalGuard;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TerminalMux {
    Zellij,
    Tmux,
    Screen,
    None,
}

#[derive(Default)]
struct TerminalEnvironment<'a> {
    term_program: Option<&'a str>,
    wezterm: bool,
    iterm: bool,
    kitty: bool,
    term: Option<&'a str>,
}

struct TmuxClient {
    term_type: String,
    term_name: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ResolvedNotifier {
    Osc9,
    Bell,
}

pub(crate) struct TerminalNotifier {
    notifier: ResolvedNotifier,
    mux: TerminalMux,
}

impl TerminalNotifier {
    pub(crate) fn new(configured: NotificationMethod) -> Option<Self> {
        let notifier = resolve_notifier(configured, detect_osc9_support)?;
        Some(Self {
            notifier,
            mux: TerminalMux::detect(),
        })
    }

    pub(crate) fn notifier(&self) -> ResolvedNotifier {
        self.notifier
    }

    pub(crate) fn supports_focus_reporting(&self) -> bool {
        self.mux != TerminalMux::Screen
    }

    pub(crate) fn notify(&self, message: &str) -> std::io::Result<()> {
        write_sequence(&notification_sequence(self.notifier, self.mux, message))
    }
}

fn detect_osc9_support() -> bool {
    let term_program = std::env::var("TERM_PROGRAM").ok();
    let term = std::env::var("TERM").ok();
    let env = TerminalEnvironment {
        term_program: term_program.as_deref(),
        wezterm: std::env::var_os("WEZTERM_VERSION").is_some(),
        iterm: std::env::var_os("ITERM_SESSION_ID").is_some()
            || std::env::var_os("ITERM_PROFILE").is_some()
            || std::env::var_os("ITERM_PROFILE_NAME").is_some(),
        kitty: std::env::var_os("KITTY_WINDOW_ID").is_some(),
        term: term.as_deref(),
    };
    let tmux = env
        .term_program
        .filter(|value| normalize_terminal_id(value) == "tmux")
        .and_then(|_| query_tmux_client());
    auto_supports_osc9(&env, tmux.as_ref())
}

fn normalize_terminal_id(value: &str) -> String {
    value
        .trim()
        .chars()
        .filter(|c| !matches!(c, ' ' | '-' | '_' | '.'))
        .collect::<String>()
        .to_ascii_lowercase()
}

fn supports_osc9(value: &str) -> bool {
    matches!(
        normalize_terminal_id(value).as_str(),
        "ghostty"
            | "iterm"
            | "iterm2"
            | "itermapp"
            | "kitty"
            | "warp"
            | "warpterminal"
            | "wezterm"
            | "xtermghostty"
            | "xtermkitty"
    )
}

fn resolve_notifier(
    configured: NotificationMethod,
    auto_supports_osc9: impl FnOnce() -> bool,
) -> Option<ResolvedNotifier> {
    match configured {
        NotificationMethod::Off => None,
        NotificationMethod::Osc9 => Some(ResolvedNotifier::Osc9),
        NotificationMethod::Bell => Some(ResolvedNotifier::Bell),
        NotificationMethod::Auto => Some(if auto_supports_osc9() {
            ResolvedNotifier::Osc9
        } else {
            ResolvedNotifier::Bell
        }),
    }
}

fn auto_supports_osc9(env: &TerminalEnvironment<'_>, tmux: Option<&TmuxClient>) -> bool {
    if let Some(term_program) = env.term_program.filter(|value| !value.trim().is_empty()) {
        if normalize_terminal_id(term_program) == "tmux" {
            return tmux.is_some_and(|client| {
                client
                    .term_type
                    .split_whitespace()
                    .next()
                    .is_some_and(supports_osc9)
                    || supports_osc9(&client.term_name)
            });
        }
        return supports_osc9(term_program);
    }
    env.wezterm || env.iterm || env.kitty || env.term.is_some_and(supports_osc9)
}

fn query_tmux_client() -> Option<TmuxClient> {
    let mut child = ProcessCommand::new("tmux")
        .args([
            "display-message",
            "-p",
            "#{client_termtype}\t#{client_termname}",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    match wait_timeout::ChildExt::wait_timeout(&mut child, TMUX_QUERY_TIMEOUT) {
        Ok(Some(status)) if status.success() => {}
        _ => {
            let _ = child.kill();
            let _ = child.wait();
            return None;
        }
    }
    let output = child.wait_with_output().ok()?;
    let output = String::from_utf8(output.stdout).ok()?;
    let (term_type, term_name) = output.trim_end_matches(['\r', '\n']).split_once('\t')?;
    Some(TmuxClient {
        term_type: term_type.into(),
        term_name: term_name.into(),
    })
}

/// A model response must not inject escape sequences into the terminal;
/// `is_control` also covers DEL and the C1 range.
fn sanitize_notification_message(message: &str) -> String {
    let sanitized = visible_text(message);
    if sanitized.is_empty() {
        FALLBACK_NOTIFICATION_MESSAGE.into()
    } else {
        sanitized
    }
}

/// Control bytes would terminate the OSC payload early or inject new
/// sequences; whitespace runs collapse so spinner frames stay tidy.
pub(crate) fn visible_text(text: &str) -> String {
    text.split(|c: char| c.is_whitespace() || c.is_control())
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}

/// OSC 2 sets the window title only; OSC 0 would stomp the icon name too.
fn window_title_sequence(mux: TerminalMux, title: &str) -> String {
    mux.wrap_for_mux(format!("\u{1b}]2;{}\u{7}", visible_text(title)))
}

pub fn set_window_title(title: &str) -> std::io::Result<()> {
    write_sequence(&window_title_sequence(TerminalMux::detect(), title))
}

pub(crate) fn ring_bell() {
    if let Err(error) = write_sequence(BELL_SEQUENCE) {
        tracing::warn!(%error, "terminal bell failed");
    }
}

fn write_mux_sequence(sequence: &str) {
    let _ = write_sequence(&TerminalMux::detect().wrap_for_mux(sequence.into()));
}

fn write_sequence(sequence: &str) -> std::io::Result<()> {
    let mut stdout = stdout().lock();
    stdout
        .write_all(sequence.as_bytes())
        .and_then(|()| stdout.flush())
}

fn notification_sequence(notifier: ResolvedNotifier, mux: TerminalMux, message: &str) -> String {
    match notifier {
        ResolvedNotifier::Osc9 => {
            let message = sanitize_notification_message(message);
            mux.wrap_for_mux(format!("\u{1b}]9;{message}\u{7}"))
        }
        ResolvedNotifier::Bell => BELL_SEQUENCE.to_string(),
    }
}

pub(crate) fn in_tmux_env() -> bool {
    std::env::var_os(TMUX_ENV).is_some()
}

/// Wraps `sequence` in tmux's DCS passthrough. Every inner ESC is doubled, so
/// an `ESC \` inside the payload does not close the wrapper early.
pub(crate) fn tmux_passthrough(sequence: &str) -> String {
    let escaped = sequence.replace('\u{1b}', "\u{1b}\u{1b}");
    format!("\u{1b}Ptmux;{escaped}\u{1b}\\")
}

/// tmux drops passthrough sequences (inline images) unless the pane allows them.
#[cfg(unix)]
pub(crate) fn enable_tmux_passthrough() {
    if !in_tmux_env() {
        return;
    }
    let status = ProcessCommand::new("tmux")
        .args(["set", "-p", "allow-passthrough", "on"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
    match status {
        Ok(status) if status.success() => {}
        Ok(status) => tracing::warn!(%status, "tmux refused allow-passthrough"),
        Err(error) => tracing::warn!(%error, "could not run tmux to allow passthrough"),
    }
}

impl TerminalMux {
    fn detect() -> Self {
        if std::env::var_os("ZELLIJ").is_some() {
            Self::Zellij
        } else if in_tmux_env() {
            Self::Tmux
        } else if std::env::var_os("STY").is_some() {
            Self::Screen
        } else {
            Self::None
        }
    }

    // tmux and screen need DCS-passthrough with every internal ESC doubled.
    // Without doubling, the `ESC \` in an OSC52 ST terminator would close
    // the DCS wrapper early and truncate the payload.
    // Zellij intercepts OSC52 natively, so we just emit the raw sequence.
    fn wrap_for_mux(&self, sequence: String) -> String {
        match self {
            Self::Zellij | Self::None => sequence,
            Self::Tmux => tmux_passthrough(&sequence),
            Self::Screen => {
                let escaped = sequence.replace('\u{1b}', "\u{1b}\u{1b}");
                format!("\u{1b}P{escaped}\u{1b}\\")
            }
        }
    }
}

impl TerminalGuard {
    pub fn init() -> Result<(Self, ratatui::DefaultTerminal)> {
        hold(Held::Screen);
        let guard = Self;
        *DRAWS.lock_unpoisoned() = Some(thread::current().id());
        let terminal = with_own_panic_hook(ratatui::try_init)?;
        write_mux_sequence(PUSH_WINDOW_TITLE_SEQUENCE);
        crate::terminal_image::init_graphics_detection();
        stdout().execute(EnableBracketedPaste)?;
        stdout().execute(EnableMouseCapture)?;
        enable_focus_change();
        push_keyboard_enhancement();
        Ok((guard, terminal))
    }
}

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        let started = Instant::now();
        restore();
        *DRAWS.lock_unpoisoned() = None;
        tracing::info!(
            elapsed_ms = started.elapsed().as_millis() as u64,
            "terminal restored"
        );
    }
}

fn restore() {
    if !hold(Held::Nothing) {
        return;
    }
    #[cfg(unix)]
    let mask = allow_from_background();
    pop_terminal_modes();
    if let Err(error) = ratatui::try_restore() {
        tracing::warn!(%error, "terminal not restored");
    }
    // After a `/reload` this thread starts others, which start commands.
    // SAFETY: only changes this thread's mask, to one it had.
    #[cfg(unix)]
    unsafe {
        libc::pthread_sigmask(libc::SIG_SETMASK, &mask, std::ptr::null_mut());
    }
}

/// Lets this thread change the terminal although the shell keeps the process in
/// the background, as after `kill -STOP` and `kill %1`. SIGTTOU would stop it.
/// Threads and child processes inherit the mask, so set the returned one again
/// before this thread starts any.
#[cfg(unix)]
fn allow_from_background() -> libc::sigset_t {
    // SAFETY: a zeroed set is valid, and only this thread's mask changes.
    unsafe {
        let mut set: libc::sigset_t = std::mem::zeroed();
        let mut before = std::mem::zeroed();
        libc::sigemptyset(&mut set);
        libc::sigaddset(&mut set, libc::SIGTTOU);
        libc::pthread_sigmask(libc::SIG_BLOCK, &set, &mut before);
        before
    }
}

/// Gives the terminal back before a forced exit, which [`StopRequest`] runs
/// on its watching thread. Call it before the UI changes anything.
#[cfg(unix)]
pub fn release_on_forced_exit() -> Option<Box<dyn Fn() + Send + Sync>> {
    const STANDARD_FDS: [RawFd; 3] = [libc::STDIN_FILENO, libc::STDOUT_FILENO, libc::STDERR_FILENO];
    // SAFETY: only asks the kernel about the descriptor.
    let terminal = STANDARD_FDS
        .into_iter()
        .find(|&fd| unsafe { libc::isatty(fd) == 1 })?;
    let release = Release::new(terminal)?;
    Some(Box::new(move || {
        allow_from_background();
        release.run();
    }))
}

#[cfg(not(unix))]
pub fn release_on_forced_exit() -> Option<Box<dyn Fn() + Send + Sync>> {
    None
}

/// Restores the terminal for a forced exit, whatever the other threads do.
/// Everything is prepared, so it takes no lock, not even that of the standard
/// output, and it does not wait: a terminal that takes no output keeps the
/// screen of the UI, but gets its own input mode back.
#[cfg(unix)]
struct Release {
    terminal: RawFd,
    mode: libc::termios,
    /// The terminal again, opened so that a write does not wait.
    output: Option<File>,
    raw_mode_off: String,
    screen_off: String,
}

#[cfg(unix)]
impl Release {
    /// Call it before the UI changes anything in {terminal}.
    fn new(terminal: RawFd) -> Option<Self> {
        // SAFETY: a zeroed termios is valid, and the call fills it.
        let mode = unsafe {
            let mut mode = std::mem::zeroed();
            (libc::tcgetattr(terminal, &mut mode) == 0).then_some(mode)?
        };
        let output = OpenOptions::new()
            .write(true)
            .custom_flags(libc::O_NONBLOCK | libc::O_NOCTTY)
            .open(CONTROLLING_TERMINAL)
            .ok();
        let mut raw_mode_off = String::new();
        crossterm::cursor::Show.write_ansi(&mut raw_mode_off).ok()?;
        let mut screen_off = format!("{STRING_TERMINATOR}{}", modes_off());
        LeaveAlternateScreen.write_ansi(&mut screen_off).ok()?;
        Some(Self {
            terminal,
            mode,
            output,
            raw_mode_off,
            screen_off,
        })
    }

    fn run(&self) {
        let held = HELD.swap(Held::Nothing as u8, Ordering::AcqRel);
        let sequence = if held == Held::Screen as u8 {
            &self.screen_off
        } else if held == Held::RawMode as u8 {
            &self.raw_mode_off
        } else {
            return;
        };
        // SAFETY: only changes the terminal, from a valid termios.
        unsafe { libc::tcsetattr(self.terminal, libc::TCSANOW, &self.mode) };
        if let Some(mut output) = self.output.as_ref() {
            let _ = output.write(sequence.as_bytes());
        }
    }
}

pub fn suspend(terminal: &mut ratatui::DefaultTerminal, stop: &StopRequest) {
    teardown();
    #[cfg(unix)]
    loop {
        // SAFETY: stops this process until the shell continues it.
        unsafe { libc::raise(libc::SIGTSTP) };
        // Taking the terminal back from the background would stop the process
        // again before it can act on the signal it was continued for.
        if !stop.in_background()
            || stop.requested_within(CONTINUED_SIGNAL_WAIT)
            || !stop.in_background()
        {
            break;
        }
    }
    resume(terminal, stop);
}

fn teardown() {
    hold(Held::Nothing);
    pop_terminal_modes();
    terminal::disable_raw_mode().ok();
    stdout().execute(LeaveAlternateScreen).ok();
    stdout().flush().ok();
}

#[cfg(windows)]
fn pop_terminal_modes() {
    write_mux_sequence(POP_WINDOW_TITLE_SEQUENCE);
    stdout().execute(crossterm::cursor::Show).ok();
    pop_keyboard_enhancement();
    stdout().execute(DisableMouseCapture).ok();
    stdout().execute(DisableBracketedPaste).ok();
}

#[cfg(not(windows))]
fn pop_terminal_modes() {
    let _ = write_sequence(&modes_off());
}

#[cfg(not(windows))]
fn modes_off() -> String {
    let mut sequence = TerminalMux::detect().wrap_for_mux(POP_WINDOW_TITLE_SEQUENCE.into());
    let _ = crossterm::cursor::Show.write_ansi(&mut sequence);
    let _ = PopKeyboardEnhancementFlags.write_ansi(&mut sequence);
    let _ = DisableFocusChange.write_ansi(&mut sequence);
    let _ = DisableMouseCapture.write_ansi(&mut sequence);
    let _ = DisableBracketedPaste.write_ansi(&mut sequence);
    sequence
}

/// Takes the terminal back, unless the UI is to stop and needs it no more.
fn resume(terminal: &mut ratatui::DefaultTerminal, stop: &StopRequest) {
    if stop.is_requested() {
        return;
    }
    hold(Held::Screen);
    write_mux_sequence(PUSH_WINDOW_TITLE_SEQUENCE);
    crate::terminal_image::invalidate();
    stdout().execute(EnterAlternateScreen).ok();
    stdout().execute(EnableBracketedPaste).ok();
    stdout().execute(EnableMouseCapture).ok();
    enable_focus_change();
    terminal::enable_raw_mode().ok();
    push_keyboard_enhancement();
    let _ = terminal.clear();
}

#[cfg(not(windows))]
fn enable_focus_change() {
    stdout().execute(EnableFocusChange).ok();
}

#[cfg(windows)]
fn enable_focus_change() {}

/// crossterm refuses the kitty command on Windows, but conhost under ConPTY
/// implements it and Windows Terminal forwards it. Without it ConPTY encodes
/// Ctrl+Backspace as BS (0x08), which the VT parser reads as Ctrl+H.
#[cfg(windows)]
const PUSH_KEYBOARD_ENHANCEMENT_SEQUENCE: &str = "\u{1b}[>1u";
#[cfg(windows)]
const POP_KEYBOARD_ENHANCEMENT_SEQUENCE: &str = "\u{1b}[<1u";

#[cfg(windows)]
fn push_keyboard_enhancement() {
    let mut out = stdout();
    if let Err(e) = write!(out, "{PUSH_KEYBOARD_ENHANCEMENT_SEQUENCE}").and_then(|()| out.flush()) {
        tracing::warn!(error = %e, "failed to enable keyboard enhancement (Kitty protocol)");
    }
}

#[cfg(not(windows))]
fn push_keyboard_enhancement() {
    if let Err(e) = stdout().execute(PushKeyboardEnhancementFlags(
        KeyboardEnhancementFlags::DISAMBIGUATE_ESCAPE_CODES,
    )) {
        tracing::warn!(error = %e, "failed to enable keyboard enhancement (Kitty protocol)");
    }
}
#[cfg(windows)]
fn pop_keyboard_enhancement() {
    let mut out = stdout();
    if let Err(e) = write!(out, "{POP_KEYBOARD_ENHANCEMENT_SEQUENCE}").and_then(|()| out.flush()) {
        tracing::warn!(error = %e, "failed to disable keyboard enhancement (Kitty protocol)");
    }
}

pub(crate) fn edit_temp_content(
    name: &str,
    content: &str,
    env: &ClientEnv,
    terminal: &mut ratatui::DefaultTerminal,
    stop: &StopRequest,
) -> Result<String, String> {
    edit_copy(name, content, env, terminal, stop).map(|edited| edited.text)
}

/// What an editor left behind.
pub struct EditedCopy {
    pub text: String,
    pub path: TempPath,
    /// The editor itself. One that goes on in a window of its own returns at once.
    pub ran_for: Duration,
}

/// Gives what is in the copy when the editor returns, and the copy. {name} is
/// at the end of the name that the user sees.
pub fn edit_copy(
    name: &str,
    content: &str,
    env: &ClientEnv,
    terminal: &mut ratatui::DefaultTerminal,
    stop: &StopRequest,
) -> Result<EditedCopy, String> {
    let suffix = copy_suffix(name)?;
    let tmp = Builder::new()
        .prefix("makima-")
        .suffix(&suffix)
        .tempfile()
        .map_err(|e| format!("Failed to create temp file: {e}"))?
        .into_temp_path();

    std::fs::write(&tmp, content).map_err(|e| format!("Failed to write temp file: {e}"))?;

    let edited = open_in_editor(&tmp, env, terminal, stop).and_then(|closed| {
        let text = std::fs::read_to_string(&tmp);
        let text = text.map_err(|e| format!("Failed to read edited content: {e}"))?;
        Ok((text, closed.ran_for))
    });
    match edited {
        Ok((text, ran_for)) => Ok(EditedCopy {
            text,
            path: tmp,
            ran_for,
        }),
        Err(error) => Err(keep_copy(tmp, content, error)),
    }
}

/// Nobody took what the user wrote into the copy, so it stays, and the error says where.
fn keep_copy(copy: TempPath, before: &str, error: String) -> String {
    if std::fs::read(&copy).is_ok_and(|now| now == before.as_bytes()) {
        return error;
    }
    match copy.keep() {
        Ok(path) => format!("{error}. {KEPT_COPY} {}", path.display()),
        Err(lost) => format!("{error}; {lost}"),
    }
}

/// The name may come from a worker: it must not lead out of the folder for temporary files.
fn copy_suffix(name: &str) -> Result<String, String> {
    let last = Path::new(name).file_name();
    let last = last.ok_or_else(|| format!("{name:?} is no name for a file"))?;
    Ok(format!("-{}", last.to_string_lossy()))
}

/// How an editor ended.
pub(crate) struct ClosedEditor {
    pub(crate) exit_code: i32,
    /// Without what the terminal took to come back.
    ran_for: Duration,
}

pub(crate) fn open_in_editor(
    path: &Path,
    env: &ClientEnv,
    terminal: &mut ratatui::DefaultTerminal,
    stop: &StopRequest,
) -> Result<ClosedEditor, String> {
    let editor = env
        .var("VISUAL")
        .or_else(|| env.var("EDITOR"))
        .ok_or("Set $VISUAL or $EDITOR to open files")?;

    let args = split(&editor).map_err(|e| format!("Failed to parse $VISUAL or $EDITOR: {e}"))?;

    if args.is_empty() {
        return Err("Empty $VISUAL or $EDITOR".to_string());
    }

    teardown();

    stop.leave_interrupts_to_editor(true);
    let began = Instant::now();
    let result = smol::block_on(run_editor(&args, path, stop));
    let ran_for = began.elapsed();
    stop.leave_interrupts_to_editor(false);

    resume(terminal, stop);

    match result {
        Ok(status) => Ok(ClosedEditor {
            exit_code: status.code().unwrap_or(-1),
            ran_for,
        }),
        Err(e) => Err(format!(
            "Failed to open {editor}: {e} - set $VISUAL or $EDITOR"
        )),
    }
}

/// Waits for the editor. When the UI is to stop, the editor is asked to end, so
/// that it saves what it can and leaves the terminal in order.
async fn run_editor(
    args: &[String],
    path: &Path,
    stop: &StopRequest,
) -> std::io::Result<ExitStatus> {
    let mut editor = AsyncCommand::new(&args[0])
        .args(&args[1..])
        .arg(path)
        .spawn()?;
    let ended = or(async { Some(editor.status().await) }, async {
        stop.requested().await;
        None
    })
    .await;
    if let Some(status) = ended {
        return status;
    }
    #[cfg(unix)]
    // SAFETY: signals a child that was still running a moment ago.
    unsafe {
        libc::kill(editor.id() as libc::pid_t, libc::SIGTERM);
    }
    or(editor.status(), async {
        smol::Timer::after(EDITOR_STOP_TIMEOUT).await;
        tracing::warn!("editor did not end, leaving it behind");
        Err(std::io::ErrorKind::TimedOut.into())
    })
    .await
}

pub(crate) fn supports_osc52() -> bool {
    Da1Feature::Osc52.is_supported()
}

fn clipboard_sequence(text: &str, mux: TerminalMux, advertised: bool) -> Result<String, String> {
    let mut sequence = String::new();
    CopyToClipboard::to_clipboard_from(text)
        .write_ansi(&mut sequence)
        .map_err(|e| e.to_string())?;
    Ok(if advertised {
        sequence
    } else {
        mux.wrap_for_mux(sequence)
    })
}

pub(crate) fn copy_to_clipboard(text: &str) -> Result<(), String> {
    let sequence = clipboard_sequence(text, TerminalMux::detect(), supports_osc52())?;
    let mut stdout = stdout().lock();
    stdout
        .write_all(sequence.as_bytes())
        .and_then(|()| stdout.flush())
        .map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_case::test_case;

    fn env<'a>(term_program: Option<&'a str>) -> TerminalEnvironment<'a> {
        TerminalEnvironment {
            term_program,
            ..TerminalEnvironment::default()
        }
    }

    #[test_case("typed" ; "unchanged")]
    #[test_case("typed and more" ; "changed")]
    fn a_copy_that_nobody_took_stays_if_the_user_wrote_in_it(after: &str) {
        const BEFORE: &str = "typed";
        const ERROR: &str = "the editor broke";
        let copy = tempfile::NamedTempFile::new().unwrap().into_temp_path();
        let path = copy.to_path_buf();
        std::fs::write(&copy, after).unwrap();
        let told = keep_copy(copy, BEFORE, ERROR.to_owned());
        assert!(told.starts_with(ERROR));
        let is_kept = after != BEFORE;
        assert_eq!(path.exists(), is_kept);
        assert_eq!(told.contains(&path.display().to_string()), is_kept);
        if is_kept {
            assert_eq!(std::fs::read_to_string(&path).unwrap(), after);
            std::fs::remove_file(path).unwrap();
        }
    }

    /// Under nextest every test has a process of its own, and so a hook of its own.
    #[test]
    fn only_a_panic_of_the_thread_that_draws_gives_the_terminal_back() {
        const MISTAKE: &str = "a mistake";
        let [heard, given_back] = [(); 2].map(|()| Arc::new(AtomicU8::new(0)));
        let count = |counter: &Arc<AtomicU8>| {
            let counter = Arc::clone(counter);
            move || {
                counter.fetch_add(1, Ordering::Relaxed);
            }
        };
        let (hear, give_back) = (count(&heard), count(&given_back));
        panic::set_hook(Box::new(move |_| hear()));
        *DRAWS.lock_unpoisoned() = Some(thread::current().id());
        with_own_panic_hook(|| {
            let before = panic::take_hook();
            panic::set_hook(Box::new(move |info| {
                give_back();
                before(info);
            }));
        });
        let counts = || [&heard, &given_back].map(|counter| counter.load(Ordering::Relaxed));
        assert!(thread::spawn(|| panic!("{MISTAKE}")).join().is_err());
        assert_eq!(counts(), [1, 0]);
        assert!(panic::catch_unwind(|| panic!("{MISTAKE}")).is_err());
        assert_eq!(counts(), [2, 1]);
        *DRAWS.lock_unpoisoned() = None;
        assert!(thread::spawn(|| panic!("{MISTAKE}")).join().is_err());
        assert_eq!(counts(), [3, 2]);
    }

    #[test_case("notes.md" => Some("-notes.md".to_owned()) ; "a_name")]
    #[test_case("../../notes.md" => Some("-notes.md".to_owned()) ; "a_way_out")]
    #[test_case("notes/.." => None ; "a_folder")]
    #[test_case("" => None ; "nothing")]
    fn a_copy_stays_in_the_folder_for_temporary_files(name: &str) -> Option<String> {
        copy_suffix(name).ok()
    }

    #[cfg(windows)]
    #[test_case(r"..\..\notes.md" ; "a_way_out")]
    #[test_case(r"C:\notes.md" ; "another_place")]
    fn a_copy_stays_in_the_folder_for_temporary_files_on_windows(name: &str) {
        assert_eq!(copy_suffix(name).unwrap(), "-notes.md");
    }

    // Simulates DCS-passthrough parsing: `ESC ESC` becomes one ESC,
    // `ESC \` ends the DCS. Panics on bad input so tests fail loudly.
    fn parse_dcs_passthrough(wrapped: &str, prefix: &str) -> String {
        let body = wrapped
            .strip_prefix(prefix)
            .unwrap_or_else(|| panic!("missing DCS prefix {prefix:?} in {wrapped:?}"));
        let bytes = body.as_bytes();
        let mut out = Vec::with_capacity(bytes.len());
        let mut i = 0;
        loop {
            match bytes.get(i) {
                None => panic!("DCS body missing ST terminator: {body:?}"),
                Some(&0x1B) => match bytes.get(i + 1) {
                    Some(&0x1B) => {
                        out.push(0x1B);
                        i += 2;
                    }
                    Some(&b'\\') => {
                        assert_eq!(
                            i + 2,
                            bytes.len(),
                            "unexpected trailing bytes after DCS ST: {:?}",
                            &bytes[i + 2..]
                        );
                        return String::from_utf8(out).expect("utf-8 body");
                    }
                    Some(b) => panic!("unexpected byte 0x{b:02x} after ESC inside DCS"),
                    None => panic!("lone trailing ESC in DCS body"),
                },
                Some(&b) => {
                    out.push(b);
                    i += 1;
                }
            }
        }
    }

    // Uses the ST terminator that crossterm emits, which puts ESC bytes
    // at the start and in the middle of the payload.
    const OSC52_WITH_ST: &str = "\u{1b}]52;c;SGVsbG8=\u{1b}\\";
    const TMUX_DCS: &str = "\u{1b}Ptmux;";
    const SCREEN_DCS: &str = "\u{1b}P";
    /// If any interior ESC stays undoubled, the first bare `ESC \` closes the DCS early.
    const MULTI_ESC_PAYLOAD: &str = "\u{1b}A\u{1b}B\u{1b}C\u{1b}\\";

    #[test]
    fn configured_notification_method_resolves_once() {
        assert_eq!(
            resolve_notifier(NotificationMethod::Osc9, || panic!("auto detection ran")),
            Some(ResolvedNotifier::Osc9)
        );
        assert_eq!(
            resolve_notifier(NotificationMethod::Bell, || panic!("auto detection ran")),
            Some(ResolvedNotifier::Bell)
        );
        assert_eq!(
            resolve_notifier(NotificationMethod::Off, || panic!("auto detection ran")),
            None
        );
        assert_eq!(
            resolve_notifier(NotificationMethod::Auto, || true),
            Some(ResolvedNotifier::Osc9)
        );
        assert_eq!(
            resolve_notifier(NotificationMethod::Auto, || false),
            Some(ResolvedNotifier::Bell)
        );
    }

    #[test]
    fn screen_is_the_only_mux_without_focus_reporting() {
        let notifier = |mux| TerminalNotifier {
            notifier: ResolvedNotifier::Osc9,
            mux,
        };

        assert!(!notifier(TerminalMux::Screen).supports_focus_reporting());
        for mux in [TerminalMux::None, TerminalMux::Tmux, TerminalMux::Zellij] {
            assert!(notifier(mux).supports_focus_reporting());
        }
    }

    #[test]
    fn auto_supports_known_osc9_terminals() {
        for value in ["Ghostty", "iTerm.app", "kitty", "WarpTerminal", "WezTerm"] {
            assert!(
                auto_supports_osc9(&env(Some(value)), None),
                "terminal: {value}"
            );
        }
    }

    #[test]
    fn term_program_precedes_terminal_specific_variables() {
        let terminal = TerminalEnvironment {
            term_program: Some("Alacritty"),
            wezterm: true,
            ..TerminalEnvironment::default()
        };
        assert!(!auto_supports_osc9(&terminal, None));
    }

    #[test]
    fn auto_uses_specific_variables_and_term_fallbacks() {
        for terminal in [
            TerminalEnvironment {
                wezterm: true,
                ..TerminalEnvironment::default()
            },
            TerminalEnvironment {
                iterm: true,
                ..TerminalEnvironment::default()
            },
            TerminalEnvironment {
                kitty: true,
                ..TerminalEnvironment::default()
            },
            TerminalEnvironment {
                term: Some("xterm-kitty"),
                ..TerminalEnvironment::default()
            },
            TerminalEnvironment {
                term: Some("xterm-ghostty"),
                ..TerminalEnvironment::default()
            },
        ] {
            assert!(auto_supports_osc9(&terminal, None));
        }
        let terminal = TerminalEnvironment {
            term: Some("xterm-256color"),
            ..TerminalEnvironment::default()
        };
        assert!(!auto_supports_osc9(&terminal, None));
    }

    #[test]
    fn auto_inside_tmux_checks_client_terminal() {
        let terminal = env(Some("tmux"));
        let ghostty = TmuxClient {
            term_type: "ghostty 1.2.3".into(),
            term_name: "xterm-256color".into(),
        };
        assert!(auto_supports_osc9(&terminal, Some(&ghostty)));
        let ghostty_name = TmuxClient {
            term_type: "xterm-256color".into(),
            term_name: "xterm-ghostty".into(),
        };
        assert!(auto_supports_osc9(&terminal, Some(&ghostty_name)));
        assert!(!auto_supports_osc9(&terminal, None));
    }

    #[test]
    fn notification_sequences_encode_message_and_keep_bell_raw() {
        const MESSAGE: &str = "Task complete";
        const OSC9_SEQUENCE: &str = "\u{1b}]9;Task complete\u{7}";

        assert_eq!(
            notification_sequence(ResolvedNotifier::Osc9, TerminalMux::None, MESSAGE),
            OSC9_SEQUENCE
        );
        assert_eq!(
            notification_sequence(ResolvedNotifier::Bell, TerminalMux::Tmux, MESSAGE),
            BELL_SEQUENCE
        );
    }

    #[test_case("\0Task\t\u{7f}complete\u{85}\nnow\u{2003}", "Task complete now" ; "strips_controls_and_collapses_whitespace")]
    #[test_case("\0\t\u{7f}\u{85}\n\u{2003}", FALLBACK_NOTIFICATION_MESSAGE ; "all_control_input_falls_back")]
    fn sanitize_notification_message_cases(message: &str, expected: &str) {
        assert_eq!(sanitize_notification_message(message), expected);
    }

    #[test]
    fn window_title_sequence_encodes_sanitized_title() {
        const TITLE: &str = "◐ building";
        const OSC2_SEQUENCE: &str = "\u{1b}]2;◐ building\u{7}";

        assert_eq!(
            window_title_sequence(TerminalMux::None, TITLE),
            OSC2_SEQUENCE
        );
        // Control bytes are gone, so what remains cannot terminate the
        // payload or start a new sequence.
        assert_eq!(
            window_title_sequence(TerminalMux::None, "\u{1b}\u{7}pwned\u{85}\ntitle"),
            "\u{1b}]2;pwned title\u{7}"
        );
        assert_eq!(
            window_title_sequence(TerminalMux::None, ""),
            "\u{1b}]2;\u{7}"
        );
    }

    #[test]
    fn window_title_roundtrips_mux_passthrough() {
        const TITLE: &str = "makima";
        const OSC2_SEQUENCE: &str = "\u{1b}]2;makima\u{7}";

        let tmux = window_title_sequence(TerminalMux::Tmux, TITLE);
        let screen = window_title_sequence(TerminalMux::Screen, TITLE);
        assert_eq!(parse_dcs_passthrough(&tmux, TMUX_DCS), OSC2_SEQUENCE);
        assert_eq!(parse_dcs_passthrough(&screen, SCREEN_DCS), OSC2_SEQUENCE);
    }

    #[test]
    fn osc9_roundtrips_mux_passthrough() {
        const MESSAGE: &str = "Task complete";
        const OSC9_SEQUENCE: &str = "\u{1b}]9;Task complete\u{7}";

        let tmux = notification_sequence(ResolvedNotifier::Osc9, TerminalMux::Tmux, MESSAGE);
        let screen = notification_sequence(ResolvedNotifier::Osc9, TerminalMux::Screen, MESSAGE);
        assert_eq!(parse_dcs_passthrough(&tmux, TMUX_DCS), OSC9_SEQUENCE);
        assert_eq!(parse_dcs_passthrough(&screen, SCREEN_DCS), OSC9_SEQUENCE);
    }

    #[test_case(TerminalMux::None, OSC52_WITH_ST, None ; "none_is_identity")]
    #[test_case(TerminalMux::Zellij, OSC52_WITH_ST, None ; "zellij_is_identity_because_it_intercepts_osc52")]
    #[test_case(TerminalMux::Tmux, OSC52_WITH_ST, Some(TMUX_DCS) ; "tmux_wrap_survives_passthrough_parser")]
    #[test_case(TerminalMux::Screen, OSC52_WITH_ST, Some(SCREEN_DCS) ; "screen_wrap_survives_passthrough_parser")]
    #[test_case(TerminalMux::Tmux, MULTI_ESC_PAYLOAD, Some(TMUX_DCS) ; "tmux_preserves_multiple_interior_esc_bytes")]
    fn wrap_for_mux_round_trips(mux: TerminalMux, payload: &str, dcs_prefix: Option<&str>) {
        let wrapped = mux.wrap_for_mux(payload.to_string());
        let unwrapped = match dcs_prefix {
            Some(prefix) => parse_dcs_passthrough(&wrapped, prefix),
            None => wrapped,
        };
        assert_eq!(unwrapped, payload);
    }

    #[test_case(TerminalMux::None, true; "direct_advertised")]
    #[test_case(TerminalMux::Tmux, true; "tmux_advertised")]
    #[test_case(TerminalMux::Screen, true; "screen_advertised")]
    #[test_case(TerminalMux::Tmux, false; "tmux_fallback")]
    #[test_case(TerminalMux::Screen, false; "screen_fallback")]
    fn clipboard_transport(mux: TerminalMux, advertised: bool) {
        const TEXT: &str = "Hello";
        let sequence = clipboard_sequence(TEXT, mux, advertised).unwrap();
        let expected = if advertised {
            OSC52_WITH_ST.to_string()
        } else {
            mux.wrap_for_mux(OSC52_WITH_ST.to_string())
        };
        assert_eq!(sequence, expected);
    }

    #[test]
    fn tmux_wrap_roundtrips_crossterm_osc52_output() {
        let mut sequence = String::new();
        CopyToClipboard::to_clipboard_from("hello, world!")
            .write_ansi(&mut sequence)
            .expect("crossterm write_ansi");
        let wrapped = TerminalMux::Tmux.wrap_for_mux(sequence.clone());
        assert_eq!(parse_dcs_passthrough(&wrapped, TMUX_DCS), sequence);
    }
}
