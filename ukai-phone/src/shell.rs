//! One thread that gives the core what happens and carries out what it says, as `ukai-core/src/lib.rs`
//! asks of a shell. Whatever waits is a task on the same thread, and tells what came of it as
//! [`News`].
//!
//! A core that ends is begun anew from what was saved, with the threads that were open. One that
//! ends too often rests first. What is told of links and streams of the one before goes nowhere, since
//! each core has [`News`] of its own.

use std::{
    collections::{BTreeMap, BTreeSet},
    future::pending,
    rc::Rc,
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use flume::{Receiver, Sender};
use futures_lite::FutureExt;
use smol::{LocalExecutor, Task, Timer, block_on};
use ukai_core_host::{
    Action, Effect, Fault, Host, Input, LinkId, QuestionId, Raw, SaveId, Start, StreamId, Time,
    Via, View,
    view::{Contact, Notice},
};
use ukai_net::{Link, Streams};

use crate::{
    api::{Listener, Store, StoreError},
    net::{Ends, Joined, News, Reader, Writer, carry, reach, tell},
};

/// About as often as a screen is drawn.
const FRAME: Duration = Duration::from_millis(16);
/// Whatever ends the core so often may do it each time.
const MOST_ENDS: usize = 3;
const ENDS_WITHIN: Duration = Duration::from_secs(60);
/// Until the store of the phone is asked again, after it failed.
const UNREAD_PAUSE: Duration = Duration::from_secs(5);
/// The next chunk of a stream waits until the core had the last one.
const QUEUED_NEWS: usize = 1;
pub(crate) const NO_CORE: &str =
    "The core of the app does not run now. It is started again within a minute.";

/// The action that asks it.
pub(crate) type Asking = Box<dyn FnOnce(QuestionId) -> Action + Send>;

pub(crate) enum Order {
    Input(Input),
    Ask {
        ask: Asking,
        reply: Sender<Result<Raw, String>>,
    },
    /// Why a text has no ticket in it.
    Check {
        text: String,
        needs_relay: bool,
        reply: Sender<Option<String>>,
    },
    News(News),
    /// After a rest, as no core runs.
    Begin,
}

struct Save {
    id: SaveId,
    slot: String,
    text: Option<String>,
    news: Sender<News>,
}

struct Linked {
    /// Once it is up.
    streams: Option<Streams>,
    /// Until the core opens the first stream.
    first: Option<Ends>,
    _task: Task<()>,
}

struct Stream {
    link: LinkId,
    writes: Sender<Vec<u8>>,
    task: Task<()>,
}

/// A core, with everything that ends with it.
struct Session {
    host: Host,
    began: Instant,
    now: Time,
    wake_at: Option<Instant>,
    news: Sender<News>,
    heard: Receiver<News>,
    joined: Option<Rc<Joined>>,
    links: BTreeMap<LinkId, Linked>,
    streams: BTreeMap<StreamId, Stream>,
    questions: BTreeMap<QuestionId, Sender<Result<Raw, String>>>,
}

impl Session {
    fn new(start: &Start) -> Result<Self, Fault> {
        let (news, heard) = flume::bounded(QUEUED_NEWS);
        Ok(Self {
            host: Host::new(start)?,
            began: Instant::now(),
            now: Time::default(),
            wake_at: None,
            news,
            heard,
            joined: None,
            links: BTreeMap::new(),
            streams: BTreeMap::new(),
            questions: BTreeMap::new(),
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
            at(self.wake_at).await;
            News::Input(Input::Tick)
        };
        heard.or(tick).await
    }

    fn hang_up(&mut self, link: LinkId) {
        if let Some(streams) = self.links.remove(&link).and_then(|linked| linked.streams) {
            streams.cut();
        }
        self.streams.retain(|_, stream| stream.link != link);
    }

    /// Everything ends at once, and the network is let go of in its own time.
    fn leave(&mut self) -> impl Future<Output = ()> + use<> {
        while let Some((link, _)) = self.links.first_key_value() {
            self.hang_up(*link);
        }
        let joined = self.joined.take();
        async {
            if let Some(joined) = joined {
                joined.close().await;
            }
        }
    }
}

struct Shell<'a> {
    executor: &'a LocalExecutor<'static>,
    listener: Arc<dyn Listener>,
    saves: Sender<Save>,
    /// Until it was read. No core runs before that: one without its key would ask for a new one.
    unread: Option<Arc<dyn Store>>,
    /// With what is saved by now.
    start: Start,
    began: Instant,
    session: Option<Session>,
    /// When the last cores ended.
    ends: Vec<Instant>,
    /// When the first of them ended after the last one that ran for long.
    lost_since: Option<Time>,
    /// When it is tried again, if none runs.
    begin_at: Option<Instant>,
    is_awake: bool,
    open: BTreeSet<String>,
    last_question: u32,
}

/// Until nobody can give an order any more.
pub(crate) fn run(
    start: Start,
    store: Arc<dyn Store>,
    listener: Arc<dyn Listener>,
    orders: &Receiver<Order>,
) {
    let executor = LocalExecutor::new();
    let (saves, to_save) = flume::unbounded();
    let saver = executor.spawn(save(Arc::clone(&store), to_save));
    let mut shell = Shell {
        executor: &executor,
        listener,
        saves,
        unread: Some(store),
        start,
        began: Instant::now(),
        session: None,
        ends: Vec::new(),
        lost_since: None,
        begin_at: None,
        is_awake: false,
        open: BTreeSet::new(),
        last_question: 0,
    };
    block_on(executor.run(async {
        shell.begin();
        while let Some(order) = shell.next(orders).await {
            shell.follow(order);
        }
        let left = shell.session.take().map(|mut session| session.leave());
        drop(shell);
        saver.await;
        if let Some(left) = left {
            left.await;
        }
    }));
}

/// One after the other, so that the newest text stays.
async fn save(store: Arc<dyn Store>, saves: Receiver<Save>) {
    while let Ok(Save {
        id,
        slot,
        text,
        news,
    }) = saves.recv_async().await
    {
        let store = Arc::clone(&store);
        let saved = smol::unblock(move || store.save(slot, text)).await;
        let problem = saved.err().map(|error| error.to_string());
        tell(&news, Input::Saved { save: id, problem }).await;
    }
}

impl Shell<'_> {
    /// The user comes first.
    async fn next(&self, orders: &Receiver<Order>) -> Option<Order> {
        let order = async { orders.recv_async().await.ok() };
        let news = async {
            match &self.session {
                Some(session) => Some(Order::News(session.next().await)),
                None => {
                    at(self.begin_at).await;
                    Some(Order::Begin)
                }
            }
        };
        order.or(news).await
    }

    /// Whether the core can have what was stored.
    fn load(&mut self) -> bool {
        let Some(store) = self.unread.take() else {
            return true;
        };
        let error = match store.load() {
            Ok(stored) => {
                self.start.stored = stored.into_iter().collect();
                self.lost_since = None;
                return true;
            }
            Err(error) => error,
        };
        tracing::error!(%error, "the store cannot be read");
        let text = format!("What this phone had stored cannot be read: {error}");
        if let StoreError::Failed { .. } = error {
            self.unread = Some(store);
            self.rest(UNREAD_PAUSE, text);
            return false;
        }
        self.listener.show(vec![View::Notice(Notice {
            text,
            is_error: true,
            thread: None,
            is_kept: false,
        })]);
        true
    }

    /// Without a core, which is begun after `pause`.
    fn rest(&mut self, pause: Duration, reason: String) {
        let since = *self.lost_since.get_or_insert_with(|| Time(wall_ms()));
        self.begin_at = Some(Instant::now() + pause);
        self.listener
            .show(vec![View::Contact(Contact::Lost { since, reason })]);
    }

    fn begin(&mut self) {
        self.begin_at = None;
        if !self.load() {
            return;
        }
        match Session::new(&self.start) {
            Ok(session) => self.session = Some(session),
            Err(fault) => return self.ended(&fault),
        }
        if self.is_awake {
            self.give(Input::Awake);
        }
        for thread in self.open.clone() {
            self.give(Input::Act(Action::Open { thread }));
        }
    }

    fn ended(&mut self, fault: &Fault) {
        tracing::error!(%fault, "a core ended");
        if let Some(mut session) = self.session.take() {
            if session.began.elapsed() >= ENDS_WITHIN {
                self.lost_since = None;
            }
            self.executor.spawn(session.leave()).detach();
            self.listener.begin_anew();
        }
        self.lost_since.get_or_insert_with(|| Time(wall_ms()));
        self.ends.retain(|at| at.elapsed() < ENDS_WITHIN);
        self.ends.push(Instant::now());
        if matches!(fault, Fault::Ended(_)) && self.ends.len() < MOST_ENDS {
            return self.begin();
        }
        self.rest(ENDS_WITHIN, fault.to_string());
    }

    fn follow(&mut self, order: Order) {
        match order {
            Order::Input(input) => {
                self.remember(&input);
                if self.session.is_none() && input == Input::Awake {
                    return self.begin();
                }
                self.give(input);
            }
            Order::Ask { ask, reply } => {
                self.last_question += 1;
                let question = QuestionId(self.last_question);
                let Some(session) = &mut self.session else {
                    let _ = reply.send(Err(NO_CORE.to_owned()));
                    return;
                };
                session.questions.insert(question, reply);
                self.give(Input::Act(ask(question)));
            }
            Order::Check {
                text,
                needs_relay,
                reply,
            } => {
                let session = self.session.as_mut();
                let problem = session.map(|it| it.host.ticket_problem(&text, needs_relay));
                let _ = reply.send(match problem {
                    Some(Ok(problem)) => problem,
                    Some(Err(fault)) => {
                        self.ended(&fault);
                        Some(fault.to_string())
                    }
                    None => Some(NO_CORE.to_owned()),
                });
            }
            Order::News(News::Input(input)) => self.give(input),
            Order::News(News::Up(link, made)) => self.up(link, made),
            Order::Begin => self.begin(),
        }
    }

    /// What the next core has to hear as well.
    fn remember(&mut self, input: &Input) {
        match input {
            Input::Awake => self.is_awake = true,
            Input::Asleep => self.is_awake = false,
            Input::Act(Action::Open { thread }) => {
                self.open.insert(thread.clone());
            }
            Input::Act(Action::Leave { thread }) => {
                self.open.remove(thread);
            }
            Input::Act(Action::Forget) => self.open.clear(),
            _ => {}
        }
    }

    fn up(&mut self, link: LinkId, made: Link) {
        let session = self.session.as_mut();
        if let Some(linked) = session.and_then(|it| it.links.get_mut(&link)) {
            let writer = Writer::Lines {
                lines: made.outgoing,
                begun: Vec::new(),
            };
            linked.first = Some((Reader::Lines(made.incoming), writer));
            linked.streams = Some(made.streams);
            self.give(Input::LinkUp { link });
        }
    }

    fn give(&mut self, input: Input) {
        let steady_ms = millis(self.began.elapsed());
        let Some(session) = &mut self.session else {
            return;
        };
        match &input {
            Input::Awake => {
                if let Some(joined) = &session.joined {
                    joined.network_changed();
                }
            }
            Input::Tick => session.wake_at = None,
            _ => {}
        }
        let now = session.host.now(wall_ms(), steady_ms);
        let effects = now.and_then(|now| {
            session.now = now;
            session.host.handle(now, &input)
        });
        match effects {
            Ok(effects) => {
                for effect in effects {
                    self.carry_out(effect);
                }
            }
            Err(fault) => self.ended(&fault),
        }
    }

    fn carry_out(&mut self, effect: Effect) {
        let Some(session) = &mut self.session else {
            return;
        };
        let news = session.news.clone();
        match effect {
            Effect::Join {
                key,
                relay,
                looks_up,
            } => {
                self.executor.spawn(session.leave()).detach();
                session.joined = Some(Rc::new(Joined::new(key, relay, looks_up)));
            }
            Effect::Leave => self.executor.spawn(session.leave()).detach(),
            Effect::Dial { link, node, places } => {
                if let Some(joined) = session.joined.clone() {
                    let reached = reach(joined, link, node, places, news);
                    let linked = Linked {
                        streams: None,
                        first: None,
                        _task: self.executor.spawn(reached),
                    };
                    session.links.insert(link, linked);
                }
            }
            Effect::HangUp { link } => session.hang_up(link),
            // No daemon sent this app.
            Effect::Open {
                via: Via::Daemon, ..
            } => {}
            Effect::Open {
                stream,
                via: Via::Link(link),
            } => {
                let linked = session.links.get_mut(&link);
                let Some((linked, streams)) =
                    linked.and_then(|it| it.streams.clone().map(|streams| (it, streams)))
                else {
                    return;
                };
                let first = linked.first.take();
                let ends = async move {
                    if first.is_some() {
                        return first;
                    }
                    let opened = streams.open().into_recv_async().await.ok()?.ok()?;
                    Some((Reader::Bytes(opened.reader), Writer::Bytes(opened.writer)))
                };
                let (writes, to_write) = flume::unbounded();
                let task = self.executor.spawn(carry(stream, ends, to_write, news));
                let opened = Stream { link, writes, task };
                session.streams.insert(stream, opened);
            }
            Effect::Write { stream, bytes } => {
                if let Some(stream) = session.streams.get(&stream) {
                    let _ = stream.writes.send(bytes);
                }
            }
            Effect::Close { stream } => {
                if let Some(Stream { task, .. }) = session.streams.remove(&stream) {
                    task.detach();
                }
            }
            Effect::Save { save, slot, text } => {
                match &text {
                    Some(text) => self.start.stored.insert(slot.clone(), text.clone()),
                    None => self.start.stored.remove(&slot),
                };
                let id = save;
                let _ = self.saves.send(Save {
                    id,
                    slot,
                    text,
                    news,
                });
            }
            Effect::Answer { question, answer } => {
                if let Some(reply) = session.questions.remove(&question) {
                    let _ = reply.send(answer);
                }
            }
            Effect::Show(views) => {
                self.listener.show(views);
                let drawn = async move {
                    Timer::after(FRAME).await;
                    tell(&news, Input::Drawn).await;
                };
                self.executor.spawn(drawn).detach();
            }
            Effect::WakeAt(at) => {
                session.wake_at = at.map(|Time(at)| {
                    Instant::now() + Duration::from_millis(at.saturating_sub(session.now.0))
                });
            }
            Effect::Log(text) => tracing::info!("{text}"),
        }
    }
}

/// Without a time, never.
async fn at(time: Option<Instant>) {
    match time {
        Some(time) => Timer::at(time).await,
        None => pending().await,
    };
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// Since 1970.
fn wall_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, millis)
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashMap,
        mem,
        sync::{
            Mutex,
            atomic::{AtomicUsize, Ordering},
        },
    };

    use makima_domain::LockExt;
    use ukai_core_host::{Screen, fresh_seed};

    use super::*;

    const EARLIER: Time = Time(1);

    #[derive(Default)]
    struct Shown {
        views: Mutex<Vec<View>>,
        begun_anew: AtomicUsize,
    }

    impl Listener for Shown {
        fn show(&self, views: Vec<View>) {
            self.views.lock_unpoisoned().extend(views);
        }

        fn begin_anew(&self) {
            self.begun_anew.fetch_add(1, Ordering::Relaxed);
        }
    }

    impl Shown {
        /// Since when the only view says that there is no core. It is forgotten then.
        fn take_since(&self) -> Time {
            let views = mem::take(&mut *self.views.lock_unpoisoned());
            match views.as_slice() {
                [View::Contact(Contact::Lost { since, .. })] => *since,
                _ => panic!("{views:?}"),
            }
        }
    }

    /// Gives these answers, the last one first.
    struct Stored(Mutex<Vec<Result<HashMap<String, String>, StoreError>>>);

    impl Store for Stored {
        fn load(&self) -> Result<HashMap<String, String>, StoreError> {
            self.0.lock_unpoisoned().pop().unwrap()
        }

        fn save(&self, _slot: String, _text: Option<String>) -> Result<(), StoreError> {
            Ok(())
        }
    }

    fn shell<'a>(executor: &'a LocalExecutor<'static>, shown: &Arc<Shown>) -> Shell<'a> {
        Shell {
            executor,
            listener: shown.clone(),
            saves: flume::unbounded().0,
            unread: None,
            start: Start {
                stored: BTreeMap::new(),
                text: String::new(),
                is_served: false,
                seed: fresh_seed(),
                screen: Screen {
                    name: String::new(),
                    needs_relay: false,
                    is_rich: false,
                    themes: Vec::new(),
                    own_menus: Vec::new(),
                    appearance: Raw::default(),
                },
            },
            began: Instant::now(),
            session: None,
            ends: Vec::new(),
            lost_since: None,
            begin_at: None,
            is_awake: false,
            open: BTreeSet::new(),
            last_question: 0,
        }
    }

    #[test]
    fn a_store_that_fails_is_read_again_before_a_core_runs() {
        const SLOT: &str = "a slot";
        const REASON: &str = "the key store is busy";
        let executor = LocalExecutor::new();
        let shown = Arc::new(Shown::default());
        let mut shell = shell(&executor, &shown);
        let stored = HashMap::from([(SLOT.to_owned(), String::new())]);
        let reason = REASON.to_owned();
        let answers = vec![Ok(stored), Err(StoreError::Failed { reason })];
        shell.unread = Some(Arc::new(Stored(Mutex::new(answers))));
        shell.begin();
        assert!(shell.session.is_none() && shell.begin_at.is_some());
        shown.take_since();
        shell.follow(Order::Begin);
        assert!(shell.session.is_some() && shell.unread.is_none());
        assert!(shell.start.stored.contains_key(SLOT));
    }

    #[test]
    fn what_is_gone_for_good_is_told_and_a_core_runs_without_it() {
        const REASON: &str = "another key sealed it";
        let executor = LocalExecutor::new();
        let shown = Arc::new(Shown::default());
        let mut shell = shell(&executor, &shown);
        let reason = REASON.to_owned();
        let answers = vec![Err(StoreError::Gone { reason })];
        shell.unread = Some(Arc::new(Stored(Mutex::new(answers))));
        shell.begin();
        assert!(shell.session.is_some());
        let views = mem::take(&mut *shown.views.lock_unpoisoned());
        assert!(matches!(views.as_slice(), [View::Notice(it)] if it.text.contains(REASON)));
    }

    #[test]
    fn a_core_that_cannot_run_is_tried_again_after_a_rest() {
        let executor = LocalExecutor::new();
        let shown = Arc::new(Shown::default());
        let (_orders, received) = flume::unbounded();
        let mut shell = shell(&executor, &shown);
        let before = Instant::now();
        shell.ended(&Fault::NotBuilt);
        assert!(shown.take_since() > EARLIER);
        assert!(shell.begin_at.is_some_and(|at| at >= before + ENDS_WITHIN));
        shell.begin_at = Some(before);
        let order = block_on(shell.next(&received)).unwrap();
        shell.follow(order);
        assert!(shell.session.is_some() && shell.begin_at.is_none());
        assert_eq!(shown.begun_anew.load(Ordering::Relaxed), 0);

        // The time goes on from the first failure, until a core ran for long.
        shell.lost_since = Some(EARLIER);
        shell.ended(&Fault::NotBuilt);
        assert_eq!(shown.take_since(), EARLIER);
        assert_eq!(shown.begun_anew.load(Ordering::Relaxed), 1);
        shell.begin();
        shell.session.as_mut().unwrap().began -= ENDS_WITHIN;
        shell.ended(&Fault::NotBuilt);
        assert!(shown.take_since() > EARLIER);
    }
}
