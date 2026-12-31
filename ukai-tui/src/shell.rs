//! Gives the core what happens and carries out what it says, as `ukai-core/src/lib.rs` asks of a
//! shell. The screens have it on their own thread, so what the core shows is on screen before the
//! next key: a field that both write into never loses one. While another program has the terminal, a
//! task has it ([`Away`]).
//!
//! A core that ends is begun anew from what was saved. One that ends too often stays down, and the
//! screens say why.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::convert::Infallible;
use std::future::pending;
use std::net::Ipv4Addr;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};
use std::{fs, io, thread};

use flume::{Receiver, Sender};
use futures_lite::{AsyncReadExt, AsyncWriteExt, FutureExt};
use makima_agent::memory::release_after_load;
use makima_storage::lock::Lock;
use makima_storage::{StateDir, StorageError, atomic_write_owner_only, now_millis};
use smol::net::TcpStream;
use smol::{Task, Timer, block_on};
use ukai_client::{ClientError, dirs, find};
use ukai_core_host::view::{Notice, SessionPart};
use ukai_core_host::{
    Action, Effect, Ended, Failed, Host, Input, QuestionId, Raw, SaveId, Screen, Start, StreamId,
    Time, Via, fresh_seed,
};

use super::world::World;

/// Until the daemon told what this machine is called.
pub(super) const NAMELESS: &str = "ukai";
/// Of the state directory of ukai.
pub const SLOTS_DIR: &str = "tui";
/// Beside the slots, all of which are read.
const SLOTS_LOCK: &str = "tui.lock";
/// A save takes no longer than the disk.
const LOCK_LIMIT: Duration = Duration::from_secs(10);
const LOCK_POLL: Duration = Duration::from_millis(5);
/// How often a shell that closes saves again since others wrote meanwhile.
const LAST_SAVES: usize = 10;
const STARTER: &str = "ukai-start";
/// Whatever ends the core so often may do it each time.
const MOST_ENDS: usize = 3;
const ENDS_WITHIN: Duration = Duration::from_secs(60);
/// The next chunk of a stream waits until the core had the last one.
const QUEUED_NEWS: usize = 1;
const CHUNK_BYTES: usize = 64 << 10;
/// What the TUI does besides what every screen can: the names that a worker has for it.
const OWN_MENUS: [&str; 10] = [
    SEARCH,
    EDIT_INPUT,
    SHOW_THINKING,
    HIDE_THINKING,
    PICK_THEME,
    SET_THEME,
    FOCUS_QUEUE,
    EXIT,
    RELOAD,
    TRUST,
];
pub(super) const SEARCH: &str = "search";
pub(super) const EDIT_INPUT: &str = "edit_input";
pub(super) const SHOW_THINKING: &str = "show_all_thinking";
pub(super) const HIDE_THINKING: &str = "collapse_all_thinking";
pub(super) const PICK_THEME: &str = "open_theme_picker";
pub(super) const SET_THEME: &str = "set_theme";
pub(super) const FOCUS_QUEUE: &str = "focus_queue";
pub(super) const EXIT: &str = "exit";
pub(super) const RELOAD: &str = "reload";
pub(super) const TRUST: &str = "trust";
const NOT_RUNNING: &str = "the core of ukai does not run";

/// What happens once, in this order. All else is in the [`World`].
#[derive(Debug)]
pub(super) enum Happened {
    /// The core ended by a mistake, as this says, and the next one shows threads from the beginning.
    Anew(String),
    Notice(Notice),
    /// This thread is to be on screen.
    Go(String),
    /// So is the form.
    NewThread,
    /// Of a thread that is open.
    Part {
        thread: String,
        part: Box<SessionPart>,
    },
    Answer {
        question: QuestionId,
        answer: Result<Raw, Failed>,
    },
}

pub(super) enum News {
    Input(Input),
    Begun(Box<Begun>),
}

pub(super) struct Begun {
    start: Start,
    token: Option<String>,
    session: Result<Session, Ended>,
}

struct Save {
    id: SaveId,
    slot: String,
    text: Option<String>,
    /// What this makima read or wrote there last.
    known: Option<String>,
    news: Sender<News>,
}

struct Stream {
    writes: Sender<Vec<u8>>,
    task: Task<()>,
}

/// A core, with everything that ends with it.
struct Session {
    host: Host,
    now: Time,
    wake_at: Option<Instant>,
    news: Sender<News>,
    heard: Receiver<News>,
    streams: BTreeMap<StreamId, Stream>,
    questions: BTreeSet<QuestionId>,
    /// How many saves are not answered yet.
    saving: usize,
}

impl Session {
    fn new(start: &Start) -> Result<Self, Ended> {
        let (news, heard) = flume::bounded(QUEUED_NEWS);
        Ok(Self {
            host: Host::new(start)?,
            now: Time::default(),
            wake_at: None,
            news,
            heard,
            streams: BTreeMap::new(),
            questions: BTreeSet::new(),
            saving: 0,
        })
    }

    async fn next(&self) -> News {
        let heard = async {
            match self.heard.recv_async().await {
                Ok(news) => news,
                Err(_) => pending().await,
            }
        };
        let tick = async {
            match self.wake_at {
                Some(at) => Timer::at(at).await,
                None => pending().await,
            };
            News::Input(Input::Tick)
        };
        heard.or(tick).await
    }

    fn handle(&mut self, input: Input, steady: Duration) -> Result<Vec<Effect>, Ended> {
        match &input {
            Input::Tick => self.wake_at = None,
            Input::Saved { .. } => self.saving -= 1,
            _ => {}
        }
        let steady_ms = u64::try_from(steady.as_millis()).unwrap_or(u64::MAX);
        self.now = self.host.now(now_millis(), steady_ms);
        self.host.handle(self.now, input)
    }
}

enum Core {
    /// Reads what is saved.
    Starting(Receiver<Box<Begun>>),
    Running(Box<Session>),
    Down,
    /// Remembers what it was told.
    #[cfg(test)]
    Played(Vec<Action>),
}

pub(super) struct Shell {
    state: StateDir,
    core: Core,
    /// With what is saved by now.
    start: Start,
    /// What lets this client in, as far as the core knows.
    token: Option<String>,
    began: Instant,
    /// When the last cores ended.
    ends: Vec<Instant>,
    saves: Sender<Save>,
    saver: Task<()>,
    #[cfg(test)]
    slow: SlowSave,
    last_question: u32,
    /// The thread on screen, which the next core has to open as well.
    open: Option<String>,
    /// How large the screen is, for the next core too.
    size: Option<Action>,
    /// How much came for the thread that was opened last, until it is drawn.
    loaded: Option<usize>,
    world: Arc<World>,
    happened: Vec<Happened>,
}

impl Shell {
    /// Starts the core on a thread, and follows the daemon from then on.
    /// `appearance` is how tools are drawn here.
    pub(super) fn start(state: StateDir, appearance: Raw, themes: Vec<String>) -> io::Result<Self> {
        let (begun, starting) = flume::bounded(1);
        let mut shell = Self::with(state.clone(), Core::Starting(starting));
        let mut start = shell.start.clone();
        start.screen.appearance = appearance;
        start.screen.themes = themes;
        thread::Builder::new()
            .name(STARTER.to_owned())
            .spawn(move || {
                start.stored = stored(&dirs::state_dir(&state).join(SLOTS_DIR));
                let token = find(&state).ok().map(|daemon| daemon.token);
                let session = Session::new(&start);
                // Nobody waits for it when the user left meanwhile.
                let _ = begun.send(Box::new(Begun {
                    start,
                    token,
                    session,
                }));
            })?;
        shell.began = Instant::now();
        Ok(shell)
    }

    fn with(state: StateDir, core: Core) -> Self {
        let (saves, to_save) = flume::unbounded();
        #[cfg(test)]
        let slow = SlowSave::default();
        let saver = smol::spawn(save(
            state.clone(),
            to_save,
            #[cfg(test)]
            Arc::clone(&slow),
        ));
        Self {
            state,
            core,
            start: Start {
                stored: BTreeMap::new(),
                text: String::new(),
                is_served: true,
                seed: fresh_seed(),
                screen: Screen {
                    name: NAMELESS.to_owned(),
                    needs_relay: false,
                    is_rich: true,
                    has_milestones: true,
                    appearance: Raw::default(),
                    themes: Vec::new(),
                    own_menus: OWN_MENUS.map(str::to_owned).into(),
                },
            },
            token: None,
            began: Instant::now(),
            ends: Vec::new(),
            saves,
            saver,
            #[cfg(test)]
            slow,
            last_question: 0,
            open: None,
            size: None,
            loaded: None,
            world: Arc::default(),
            happened: Vec::new(),
        }
    }

    pub(super) fn world(&self) -> Arc<World> {
        Arc::clone(&self.world)
    }

    pub(super) fn take_happened(&mut self) -> Vec<Happened> {
        std::mem::take(&mut self.happened)
    }

    /// The next thing for [`Self::hear`].
    pub(super) async fn heard(&self) -> News {
        match &self.core {
            Core::Starting(begun) => match begun.recv_async().await {
                Ok(begun) => News::Begun(begun),
                Err(_) => pending().await,
            },
            Core::Running(session) => session.next().await,
            _ => pending().await,
        }
    }

    pub(super) fn hear(&mut self, news: News) {
        match news {
            News::Input(input) => self.give(input),
            News::Begun(begun) => {
                let Begun {
                    start,
                    token,
                    session,
                } = *begun;
                self.start = start;
                self.token = token;
                self.begin(session);
            }
        }
    }

    pub(super) fn act(&mut self, action: Action) {
        match &action {
            Action::Open { thread } => {
                self.open = Some(thread.clone());
                self.loaded = Some(0);
            }
            Action::Leave { .. } => self.open = None,
            Action::Resize { .. } => self.size = Some(action.clone()),
            _ => {}
        }
        #[cfg(test)]
        if let Core::Played(acted) = &mut self.core {
            return acted.push(action);
        }
        self.give(Input::Act(action));
    }

    /// Does something that [`Happened::Answer`] answers.
    pub(super) fn question(&mut self, act: impl FnOnce(QuestionId) -> Action) -> QuestionId {
        self.last_question += 1;
        let question = QuestionId(self.last_question);
        match &mut self.core {
            Core::Starting(_) | Core::Down => self.happened.push(Happened::Answer {
                question,
                answer: Err(Failed::undone(NOT_RUNNING)),
            }),
            Core::Running(session) => {
                session.questions.insert(question);
            }
            #[cfg(test)]
            Core::Played(_) => {}
        }
        self.act(act(question));
        question
    }

    /// Once all of the thread is drawn. The core keeps what it took itself.
    pub(super) fn release_load_memory(&mut self) {
        if let Some(loaded) = self.loaded.take() {
            release_after_load(loaded);
        }
    }

    fn begin(&mut self, session: Result<Session, Ended>) {
        match session {
            Ok(session) => self.core = Core::Running(Box::new(session)),
            Err(fault) => return self.ended(&fault),
        }
        if let Some(token) = self.token.clone() {
            self.give(Input::Token(token));
        }
        self.give(Input::Awake);
        if let Some(size) = self.size.clone() {
            self.give(Input::Act(size));
        }
        if let Some(thread) = self.open.clone() {
            self.give(Input::Act(Action::Open { thread }));
        }
    }

    fn ended(&mut self, fault: &Ended) {
        tracing::error!(%fault, "a core ended");
        if let Core::Running(session) = std::mem::replace(&mut self.core, Core::Down) {
            // The core may have asked the daemon already.
            let answers = session.questions.iter().map(|question| Happened::Answer {
                question: *question,
                answer: Err(Failed {
                    text: fault.to_string(),
                    may_be_done: true,
                }),
            });
            self.happened.extend(answers);
        }
        self.happened.push(Happened::Anew(fault.to_string()));
        self.world = Arc::default();
        self.ends.retain(|at| at.elapsed() < ENDS_WITHIN);
        self.ends.push(Instant::now());
        if self.ends.len() < MOST_ENDS {
            return self.begin(Session::new(&self.start));
        }
        Arc::make_mut(&mut self.world).fault = Some(fault.to_string());
    }

    /// What an effect brings about at once comes after the other effects.
    fn give(&mut self, input: Input) {
        let mut inputs = VecDeque::from([input]);
        while let Some(input) = inputs.pop_front() {
            if let Input::Token(token) = &input {
                self.token = Some(token.clone());
            }
            if let (Input::Received { bytes, .. }, Some(loaded)) = (&input, &mut self.loaded) {
                *loaded += bytes.len();
            }
            let Core::Running(session) = &mut self.core else {
                return;
            };
            match session.handle(input, self.began.elapsed()) {
                Ok(effects) => {
                    for effect in effects {
                        inputs.extend(self.carry_out(effect));
                    }
                }
                Err(fault) => return self.ended(&fault),
            }
        }
    }

    fn carry_out(&mut self, effect: Effect) -> Option<Input> {
        let Core::Running(session) = &mut self.core else {
            return None;
        };
        match effect {
            Effect::Open {
                stream,
                via: Via::Daemon,
            } => {
                let (writes, to_write) = flume::unbounded();
                let (state, token) = (self.state.clone(), self.token.clone());
                let carried = carry(state, token, stream, to_write, session.news.clone());
                let task = smol::spawn(carried);
                session.streams.insert(stream, Stream { writes, task });
            }
            Effect::Write { stream, bytes } => {
                if let Some(stream) = session.streams.get(&stream) {
                    let _ = stream.writes.send(bytes);
                }
            }
            Effect::Close { stream } => {
                // It ends by itself once all is written.
                if let Some(Stream { task, .. }) = session.streams.remove(&stream) {
                    task.detach();
                }
            }
            Effect::Save { save, slot, text } => {
                let known = match &text {
                    Some(text) => self.start.stored.insert(slot.clone(), text.clone()),
                    None => self.start.stored.remove(&slot),
                };
                session.saving += 1;
                let _ = self.saves.send(Save {
                    id: save,
                    slot,
                    text,
                    known,
                    news: session.news.clone(),
                });
            }
            Effect::Answer { question, answer } => {
                if session.questions.remove(&question) {
                    self.happened.push(Happened::Answer { question, answer });
                }
            }
            Effect::Show(views) => {
                let world = Arc::make_mut(&mut self.world);
                let happened = views.into_iter().filter_map(|view| world.take(view));
                self.happened.extend(happened);
                return Some(Input::Drawn);
            }
            Effect::WakeAt(at) => {
                session.wake_at = at.map(|Time(at)| {
                    Instant::now() + Duration::from_millis(at.saturating_sub(session.now.0))
                });
            }
            Effect::Log(text) => tracing::info!("{text}"),
            // The daemon is the one on the network.
            Effect::Join { .. }
            | Effect::Leave
            | Effect::Dial { .. }
            | Effect::HangUp { .. }
            | Effect::Open {
                via: Via::Link(_), ..
            } => {}
        }
        None
    }

    /// Goes on while nobody looks.
    pub(super) fn go_on(mut self) -> Away {
        let (back, over) = flume::bounded::<Infallible>(0);
        let shell = smol::spawn(async move {
            loop {
                let heard = {
                    let over = async {
                        let _ = over.recv_async().await;
                        None
                    };
                    over.or(async { Some(self.heard().await) }).await
                };
                match heard {
                    Some(heard) => self.hear(heard),
                    None => return self,
                }
            }
        });
        Away { back, shell }
    }

    fn is_saving(&self) -> bool {
        matches!(&self.core, Core::Running(session) if session.saving > 0)
    }

    /// Whatever was typed is on the disk after this.
    pub(super) fn close(self) {
        block_on(self.end());
    }

    async fn end(mut self) {
        // Another makima may have written since the last save, also while this one makes its last.
        for _ in 0..LAST_SAVES {
            for (slot, text) in stored(&dirs::state_dir(&self.state).join(SLOTS_DIR)) {
                let text = Some(text);
                self.give(Input::Stored { slot, text });
            }
            self.give(Input::Asleep);
            if !self.is_saving() {
                break;
            }
            // The answer to a save comes after what another makima had there.
            while self.is_saving() {
                let news = self.heard().await;
                self.hear(news);
            }
        }
        drop(self.core);
        drop(self.saves);
        self.saver.await;
    }

    #[cfg(test)]
    pub(super) fn played(world: World) -> Self {
        let state = StateDir::from_path("/nowhere".into());
        let mut shell = Self::with(state, Core::Played(Vec::new()));
        shell.world = world.into();
        shell
    }

    #[cfg(test)]
    pub(super) fn break_core(&mut self) {
        self.ended(&Ended(String::new()));
    }

    #[cfg(test)]
    pub(super) fn show(&mut self, view: ukai_core_host::View) {
        let happened = Arc::make_mut(&mut self.world).take(view);
        self.happened.extend(happened);
    }

    #[cfg(test)]
    pub(super) fn answer(&mut self, question: QuestionId, answer: Result<Raw, Failed>) {
        self.happened.push(Happened::Answer { question, answer });
    }

    #[cfg(test)]
    pub(super) fn take_acted(&mut self) -> Vec<Action> {
        match &mut self.core {
            Core::Played(acted) => std::mem::take(acted),
            _ => Vec::new(),
        }
    }
}

/// A shell that nobody looks at.
pub(super) struct Away {
    back: Sender<Infallible>,
    shell: Task<Shell>,
}

impl Away {
    pub(super) fn end(self) -> Shell {
        drop(self.back);
        block_on(self.shell)
    }
}

/// Moves the bytes of a stream both ways, until the daemon is done or `writes` is.
async fn carry(
    state: StateDir,
    token: Option<String>,
    stream: StreamId,
    writes: Receiver<Vec<u8>>,
    news: Sender<News>,
) {
    let found = smol::unblock(move || {
        let daemon = find(&state)?;
        daemon.check_version()?;
        Ok::<_, ClientError>(daemon)
    });
    let mut other_token = None;
    let reason = match found.await {
        // What the core wrote has the old one in it.
        Ok(daemon) if Some(&daemon.token) != token.as_ref() => {
            other_token = Some(daemon.token);
            ClientError::Closed
        }
        Ok(daemon) => match connect(daemon.port).await {
            Ok(ends) => match exchange(ends, stream, &writes, &news).await {
                Some(reason) => reason,
                None => return,
            },
            Err(error) => error.into(),
        },
        Err(error) => error,
    };
    let reason = Some(reason.to_string());
    tell(&news, Input::Closed { stream, reason }).await;
    if let Some(token) = other_token {
        tell(&news, Input::Token(token)).await;
    }
}

async fn connect(port: u16) -> io::Result<TcpStream> {
    let stream = TcpStream::connect((Ipv4Addr::LOCALHOST, port)).await?;
    stream.set_nodelay(true)?;
    Ok(stream)
}

/// Why the daemon was done first, if it was.
async fn exchange(
    ends: TcpStream,
    stream: StreamId,
    writes: &Receiver<Vec<u8>>,
    news: &Sender<News>,
) -> Option<ClientError> {
    let (mut reader, mut writer) = (ends.clone(), ends);
    let read = async {
        let mut chunk = vec![0; CHUNK_BYTES];
        loop {
            match reader.read(&mut chunk).await {
                Ok(0) => return Some(ClientError::Closed),
                Ok(length) => {
                    let bytes = chunk[..length].to_vec();
                    tell(news, Input::Received { stream, bytes }).await;
                }
                Err(error) => return Some(error.into()),
            }
        }
    };
    let write = async {
        while let Ok(bytes) = writes.recv_async().await {
            if writer.write_all(&bytes).await.is_err() {
                // The daemon may have said why, and the reader comes to that.
                return pending().await;
            }
        }
        None
    };
    read.or(write).await
}

async fn tell(news: &Sender<News>, input: Input) {
    // Without a core nobody has to know.
    let _ = news.send_async(News::Input(input)).await;
}

/// Where a save stands still in a test: before it looks at what is there, or before it writes.
#[cfg(test)]
#[derive(Clone, Copy, PartialEq)]
enum Slow {
    Before,
    Between,
}

/// Says that it is there, and goes on once the other end is dropped.
#[cfg(test)]
type SlowSave = Arc<std::sync::Mutex<Option<(Slow, Sender<()>, Receiver<()>)>>>;

#[cfg(test)]
fn slow_down(slow: &SlowSave, at: Slow) {
    let here = slow.lock().unwrap().take_if(|(wanted, ..)| *wanted == at);
    if let Some((_, reached, go_on)) = here {
        let _ = reached.send(());
        let _ = go_on.recv();
    }
}

/// One after the other, so that the newest text stays. The core hears first of what another makima
/// wrote there, and saves again if both have something. So nobody may write between a look at the slot
/// and the save.
async fn save(state: StateDir, saves: Receiver<Save>, #[cfg(test)] slow: SlowSave) {
    while let Ok(Save {
        id,
        slot,
        text,
        known,
        news,
    }) = saves.recv_async().await
    {
        let (path, new) = (dirs::state_dir(&state).join(SLOTS_DIR).join(&slot), text);
        let lock = dirs::state_dir(&state).join(SLOTS_LOCK);
        #[cfg(test)]
        let slow = Arc::clone(&slow);
        let (before, saved) = smol::unblock(move || {
            #[cfg(test)]
            slow_down(&slow, Slow::Before);
            let lock = Lock::acquire_within(&lock, LOCK_LIMIT, LOCK_POLL);
            // Some file systems have none, and what was typed is worth more than what may be lost.
            let _lock = lock.inspect_err(|error| tracing::warn!(%error, "saving without a lock"));
            let before = fs::read_to_string(&path).ok();
            #[cfg(test)]
            slow_down(&slow, Slow::Between);
            (before, write_slot(&path, new))
        })
        .await;
        let problem = saved.err().map(|error| error.to_string());
        let stored = before.filter(|before| known.as_ref() != Some(before));
        let stored = stored.map(|text| Input::Stored {
            slot,
            text: Some(text),
        });
        // A shell that closes does not listen any more, and the next save must not wait for it.
        let told = async move {
            for input in stored
                .into_iter()
                .chain([Input::Saved { save: id, problem }])
            {
                tell(&news, input).await;
            }
        };
        smol::spawn(told).detach();
    }
}

fn write_slot(path: &Path, text: Option<String>) -> Result<(), StorageError> {
    match text {
        Some(text) => {
            path.parent().map_or(Ok(()), fs::create_dir_all)?;
            atomic_write_owner_only(path, text.as_bytes())
        }
        None => match fs::remove_file(path) {
            Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error.into()),
            _ => Ok(()),
        },
    }
}

/// Every slot by its name. One that cannot be read is as if it was not there.
fn stored(slots: &Path) -> BTreeMap<String, String> {
    let files = fs::read_dir(slots).into_iter().flatten().flatten();
    let slots = files.filter_map(|file| {
        let slot = file.file_name().into_string().ok()?;
        match fs::read_to_string(file.path()) {
            Ok(text) => Some((slot, text)),
            Err(error) => {
                tracing::warn!(slot, %error, "a slot cannot be read");
                None
            }
        }
    });
    slots.collect()
}

#[cfg(test)]
mod tests {
    use std::io::{BufRead, BufReader, Write};
    use std::net::{TcpListener, TcpStream as Socket};

    use makima_agent::test_util::{HANG_GUARD, poll_until};
    use serde_json::{Value, json};
    use test_case::test_case;
    use ukai_core_host::view::Contact;
    use ukai_core_host::{ComposeAction, NewThreadAction, SessionAction, Written};

    use super::*;

    const TYPED: &str = "half a thought";
    const REVISION: u32 = 1;

    /// Hears until `done` finds something.
    fn hear_until<T>(shell: &mut Shell, mut done: impl FnMut(&mut Shell) -> Option<T>) -> T {
        let heard = async {
            loop {
                if let Some(found) = done(shell) {
                    return Some(found);
                }
                let news = shell.heard().await;
                shell.hear(news);
            }
        };
        let late = async {
            Timer::after(HANG_GUARD).await;
            None
        };
        block_on(heard.or(late)).expect("it happens")
    }

    fn running(state: &StateDir) -> Shell {
        let mut shell = Shell::start(state.clone(), Raw::default(), Vec::new()).unwrap();
        hear_until(&mut shell, |shell| {
            matches!(shell.core, Core::Running(_)).then_some(())
        });
        shell
    }

    fn write(shell: &mut Shell, text: &str) {
        for act in [
            NewThreadAction::Open { project: None },
            NewThreadAction::Write(Written {
                revision: REVISION,
                text: text.to_owned(),
                caret: 0,
            }),
        ] {
            shell.act(Action::NewThread(act));
        }
    }

    #[test]
    fn what_was_typed_is_there_the_next_time() {
        let dir = tempfile::tempdir().unwrap();
        let state = StateDir::from_path(dir.path().join("makima"));
        let mut shell = running(&state);
        write(&mut shell, TYPED);
        shell.close();
        let mut shell = running(&state);
        shell.act(Action::NewThread(NewThreadAction::Open { project: None }));
        assert_eq!(shell.world.form.as_ref().unwrap().field.text, TYPED);
    }

    #[test]
    fn what_was_saved_is_there_after_the_core_ended() {
        let dir = tempfile::tempdir().unwrap();
        let mut shell = running(&StateDir::from_path(dir.path().join("makima")));
        write(&mut shell, TYPED);
        shell.break_core();
        assert!(shell.world.form.is_none(), "it is another core");
        shell.act(Action::NewThread(NewThreadAction::Open { project: None }));
        assert_eq!(shell.world.form.as_ref().unwrap().field.text, TYPED);
    }

    #[test]
    fn two_that_close_keep_the_drafts_of_both() {
        const THREAD: &str = "a thread";
        /// The core wrote into the field when it made it, and when the thread was opened.
        const OPENED: u32 = 2;
        let dir = tempfile::tempdir().unwrap();
        let state = StateDir::from_path(dir.path().join("makima"));
        let (mut one, mut other) = (running(&state), running(&state));
        write(&mut one, TYPED);
        let thread = THREAD.to_owned();
        other.act(Action::Open {
            thread: thread.clone(),
        });
        let write = ComposeAction::Write(Written {
            revision: OPENED,
            text: THREAD.to_owned(),
            caret: 0,
        });
        let act = SessionAction::Compose(write);
        other.act(Action::Thread { thread, act });
        one.close();
        other.close();
        let slots = stored(&dirs::state_dir(&state).join(SLOTS_DIR));
        let drafts = slots.values().next().unwrap();
        assert!(
            drafts.contains(TYPED) && drafts.contains(THREAD),
            "{drafts}"
        );
    }

    /// A thread that is open, with something typed in it.
    fn write_to(shell: &mut Shell, text: &str) {
        const OPENED: u32 = 2;
        let thread = "a thread".to_owned();
        shell.act(Action::Open {
            thread: thread.clone(),
        });
        let write = ComposeAction::Write(Written {
            revision: OPENED,
            text: text.to_owned(),
            caret: 0,
        });
        let act = SessionAction::Compose(write);
        shell.act(Action::Thread { thread, act });
    }

    /// The disk is slow, and one of the two knows nothing of what the other one saves meanwhile.
    #[test_case(Slow::Between ; "in_the_middle_of_a_save")]
    #[test_case(Slow::Before ; "before_the_last_save")]
    fn a_slow_save_takes_nothing_from_another_makima(slow: Slow) {
        const OTHER: &str = "in the other one";
        const AT_ONCE: Duration = Duration::from_millis(500);
        let dir = tempfile::tempdir().unwrap();
        let state = StateDir::from_path(dir.path().join("makima"));
        let (mut one, mut other) = (running(&state), running(&state));
        if matches!(slow, Slow::Before) {
            // The next letter waits for the next save, which is that of the end.
            write(&mut one, "half");
            hear_until(&mut one, |one| {
                let is_saved = matches!(&one.core, Core::Running(session) if session.saving == 0);
                is_saved.then_some(())
            });
        }
        let (reached, held) = flume::bounded(1);
        let (go_on, over) = flume::bounded::<()>(0);
        *one.slow.lock().unwrap() = Some((slow, reached, over));
        one.act(Action::NewThread(NewThreadAction::Open { project: None }));
        let revision = one.world.form.as_ref().unwrap().field.revision;
        one.act(Action::NewThread(NewThreadAction::Write(Written {
            revision,
            text: TYPED.to_owned(),
            caret: 0,
        })));
        let (closed, one_is_closed) = flume::bounded(1);
        let one = thread::spawn(move || {
            one.close();
            let _ = closed.send(());
        });
        held.recv_timeout(HANG_GUARD).unwrap();

        write_to(&mut other, OTHER);
        let (other_closed, other_is_closed) = flume::bounded(1);
        let other = thread::spawn(move || {
            other.close();
            let _ = other_closed.send(());
        });
        // It may have to wait for the slow one.
        let _ = other_is_closed.recv_timeout(AT_ONCE);
        drop(go_on);
        one_is_closed.recv_timeout(HANG_GUARD).unwrap();
        one.join().unwrap();
        other.join().unwrap();
        let slots = stored(&dirs::state_dir(&state).join(SLOTS_DIR));
        let drafts = slots.values().next().unwrap();
        assert!(drafts.contains(TYPED) && drafts.contains(OTHER), "{drafts}");
    }

    #[test]
    fn without_a_daemon_there_is_a_reason_and_every_question_has_an_answer() {
        let dir = tempfile::tempdir().unwrap();
        let mut shell = running(&StateDir::from_path(dir.path().join("makima")));
        let asked = shell.question(|question| Action::Ask {
            question: Some(question),
            method: "_ukai/nodes/list".to_owned(),
            params: Raw::default(),
        });
        let reason = hear_until(&mut shell, |shell| {
            let happened = shell.take_happened().into_iter();
            let mut answers = happened.filter_map(|happened| match happened {
                Happened::Answer { question, answer } if question == asked => {
                    answer.err().map(|failed| failed.text)
                }
                _ => None,
            });
            answers.next()
        });
        assert_eq!(reason, ukai_client::NO_DAEMON);
        hear_until(&mut shell, |shell| {
            matches!(shell.world.contact, Contact::Lost { .. }).then_some(())
        });
    }

    #[test]
    fn a_core_that_ends_too_often_stays_down_and_says_why() {
        let mut shell = Shell::played(World::default());
        let fault = Ended(String::new());
        for _ in 1..MOST_ENDS {
            shell.ended(&fault);
            assert!(matches!(shell.core, Core::Running(_)));
        }
        shell.ended(&fault);
        assert!(matches!(shell.core, Core::Down));
        assert_eq!(shell.world.fault, Some(fault.to_string()));
    }

    /// Answers everything with an empty list.
    fn serve(mut stream: Socket) {
        let lines = BufReader::new(stream.try_clone().unwrap()).lines();
        for line in lines.map_while(Result::ok) {
            let asked: Value = serde_json::from_str(&line).unwrap();
            let answer = json!({ "id": asked["id"], "result": [] });
            if writeln!(stream, "{answer}").is_err() {
                return;
            }
        }
    }

    #[test]
    fn bytes_go_both_ways_until_one_end_is_done() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        let served = thread::spawn(move || serve(listener.accept().unwrap().0));
        let (writes, to_write) = flume::unbounded();
        let (news, heard) = flume::unbounded();
        let stream = StreamId(1);
        let carried = smol::spawn(async move {
            let ends = connect(port).await.unwrap();
            exchange(ends, stream, &to_write, &news).await.is_none()
        });
        writes.send(b"{\"id\":1,\"params\":{}}\n".to_vec()).unwrap();
        // It may come in several pieces.
        let mut answer = Vec::new();
        let answered = block_on(poll_until(HANG_GUARD, || {
            if let Ok(News::Input(Input::Received { bytes, .. })) = heard.try_recv() {
                answer.extend(bytes);
            }
            answer.ends_with(b"\n").then_some(())
        }));
        assert!(answered.is_some(), "no answer");
        assert!(String::from_utf8(answer).unwrap().contains("\"result\":[]"));
        drop(writes);
        assert!(block_on(carried), "the daemon was done first");
        served.join().unwrap();
    }
}
