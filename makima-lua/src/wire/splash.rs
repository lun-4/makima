//! The splash on both ends. The worker's [`SplashPainter`] draws a frame once
//! the client took the one before, so a client that stops looking costs
//! nothing.

use std::future::pending;
use std::sync::Arc;
use std::time::{Duration, Instant};

use makima_protocol::buffer::{BufferDiff, BufferSnapshot, BufferUpdate};
use makima_protocol::method::{SPLASH_HIDE, SPLASH_SHOW, SPLASH_TAKEN, SPLASH_UPDATE};
#[cfg(debug_assertions)]
use makima_protocol::rpc::Message;
use makima_protocol::rpc::{CodecError, encode_notification};
use makima_protocol::splash::{SplashHide, SplashShow, SplashTaken, SplashUpdate};
#[cfg(debug_assertions)]
use serde_json::from_value;
use smol::Timer;

use super::convert::wire_lines;
use super::port::{CallQueue, PortMessage};
use super::shown::{ShownBuffer, advance};
use super::{Tasks, next_done};
use crate::splash::splash_fade;
use crate::{EventHandle, SPLASH_FADE, SplashFrame, SplashLines};

/// The fastest the worker draws.
const FRAME_INTERVAL: Duration = Duration::from_millis(16);

/// Draws one show of the splash.
struct SplashPainter {
    show: SplashShow,
    since: Instant,
    /// What the client has, `None` while it needs a snapshot.
    shown: Option<BufferSnapshot>,
    /// The client waits for a frame even if nothing moves.
    owed: bool,
    /// The renderer has nothing to draw.
    dead: bool,
}

impl SplashPainter {
    fn new(show: SplashShow) -> Self {
        Self {
            show,
            since: Instant::now(),
            shown: None,
            owed: true,
            dead: false,
        }
    }

    fn elapsed_secs(&self) -> f32 {
        self.show.elapsed_secs + self.since.elapsed().as_secs_f32()
    }

    fn wants_frame(&self) -> bool {
        let moving = self.show.animate || self.elapsed_secs() < SPLASH_FADE.as_secs_f32();
        self.owed || (moving && !self.dead)
    }

    /// `None` when the host is gone. The answer closes when the renderer was
    /// too slow or another request overtook this one.
    fn request(&self, host: &EventHandle) -> Option<flume::Receiver<Option<SplashFrame>>> {
        let elapsed = self.elapsed_secs();
        host.request_splash_frame(
            self.show.width,
            self.show.height,
            elapsed,
            splash_fade(elapsed),
        )
    }

    /// A frame like the one before is sent too: the client paces the next one
    /// by taking it.
    fn drawn(&mut self, frame: Option<SplashFrame>) -> SplashUpdate {
        self.owed = false;
        self.dead = frame.is_none();
        let lines = frame.map(SplashFrame::into_lines).unwrap_or_default();
        let update = match &mut self.shown {
            Some(shown) => {
                let version = shown.version;
                BufferUpdate::Diff(advance(shown, &lines).unwrap_or(BufferDiff {
                    base: version,
                    version,
                    splices: Vec::new(),
                }))
            }
            shown => {
                let snapshot = shown.insert(BufferSnapshot {
                    version: 0,
                    lines: wire_lines(&[], &lines),
                });
                BufferUpdate::Snapshot(snapshot.clone())
            }
        };
        SplashUpdate {
            show: self.show.show,
            update,
        }
    }

    fn taken(&mut self, version: Option<u64>) {
        if self.shown.as_ref().map(|shown| shown.version) != version {
            self.shown = None;
            self.owed = true;
        }
    }

    async fn paint(
        mut self,
        host: EventHandle,
        taken: flume::Receiver<Option<u64>>,
        send: impl Fn(String),
    ) -> Result<(), CodecError> {
        while self.wants_frame() {
            let started = Instant::now();
            let Some(answer) = self.request(&host) else {
                return Ok(());
            };
            if let Ok(frame) = answer.recv_async().await {
                send(encode_notification(SPLASH_UPDATE, &self.drawn(frame))?);
                let Ok(version) = taken.recv_async().await else {
                    return Ok(());
                };
                self.taken(version);
            }
            Timer::at(started + FRAME_INTERVAL).await;
        }
        Ok(())
    }
}

/// The splash a worker's client shows. Dropping it stops the painter at once.
pub(super) struct SplashScreen {
    show: u64,
    taken: flume::Sender<Option<u64>>,
    painting: Tasks<()>,
}

impl SplashScreen {
    pub(super) fn open(
        show: SplashShow,
        host: EventHandle,
        send: impl Fn(String) + 'static,
    ) -> Self {
        let (taken, answers) = flume::unbounded();
        let id = show.show;
        let painter = SplashPainter::new(show).paint(host, answers, send);
        let painting = Tasks::new();
        painting.push(Box::pin(async move {
            if let Err(error) = painter.await {
                tracing::error!(%error, "a splash frame did not encode");
            }
        }));
        Self {
            show: id,
            taken,
            painting,
        }
    }

    pub(super) fn is(&self, show: u64) -> bool {
        self.show == show
    }

    pub(super) fn taken(&self, taken: &SplashTaken) {
        if self.is(taken.show) {
            let _ = self.taken.send(taken.version);
        }
    }
}

/// Keeps {splash} painting. Resolves once it has nothing left to paint.
pub(super) async fn painted(splash: &mut Option<SplashScreen>) {
    match splash {
        Some(splash) => next_done(&mut splash.painting).await,
        None => pending().await,
    }
}

/// The client's copy of the frames.
#[derive(Default)]
struct ShownSplash(Option<ShownBuffer>);

impl ShownSplash {
    /// `None` when {update} does not fit, and only a snapshot can.
    fn update(&mut self, update: BufferUpdate) -> Option<SplashLines> {
        match (self.0.as_mut(), update) {
            (Some(shown), update) => shown
                .update(update)
                .inspect_err(|error| tracing::warn!(%error, "asking for a whole splash frame"))
                .ok()?,
            (None, BufferUpdate::Snapshot(snapshot)) => {
                self.0 = Some(ShownBuffer::new(&snapshot));
            }
            (None, BufferUpdate::Diff(_)) => return None,
        }
        self.0.as_ref().map(|shown| shown.lines().read())
    }

    fn version(&self) -> Option<u64> {
        self.0.as_ref().and_then(ShownBuffer::version)
    }
}

/// What the UI does with its splash.
pub(super) enum SplashCall {
    Show {
        show: SplashShow,
        frames: flume::Sender<SplashLines>,
    },
    Taken {
        show: u64,
    },
    Hide {
        show: u64,
    },
}

/// The client's end of the splash that its UI shows.
#[derive(Default)]
pub(super) struct SplashReceiver(Option<Receiving>);

struct Receiving {
    show: u64,
    asked: SplashShow,
    shown: ShownSplash,
    frames: flume::Sender<SplashLines>,
}

impl SplashReceiver {
    /// The message that tells the worker of {call}, unless another splash is
    /// up by now.
    pub(super) fn call(&mut self, call: SplashCall) -> Result<Option<String>, CodecError> {
        match call {
            SplashCall::Show { show, frames } => {
                self.0 = Some(Receiving {
                    show: show.show,
                    asked: show.clone(),
                    shown: ShownSplash::default(),
                    frames,
                });
                encode_notification(SPLASH_SHOW, &show).map(Some)
            }
            SplashCall::Taken { show } => self
                .current(show)
                .map(|current| encode_taken(show, current.shown.version()))
                .transpose(),
            SplashCall::Hide { show } => {
                if self.current(show).is_none() {
                    return Ok(None);
                }
                self.0 = None;
                encode_notification(SPLASH_HIDE, &SplashHide { show }).map(Some)
            }
        }
    }

    /// Asks another connection for the splash that is up.
    pub(super) fn show_again(&mut self) -> Result<Option<String>, CodecError> {
        let Some(current) = &mut self.0 else {
            return Ok(None);
        };
        current.shown = ShownSplash::default();
        encode_notification(SPLASH_SHOW, &current.asked).map(Some)
    }

    /// Hands a frame to the UI. Answers what to tell the worker right away.
    pub(super) fn receive(&mut self, update: SplashUpdate) -> Result<Option<String>, CodecError> {
        let SplashUpdate { show, update } = update;
        let Some(current) = self.current(show) else {
            return Ok(None);
        };
        match current.shown.update(update) {
            Some(lines) => {
                let _ = current.frames.send(lines);
                Ok(None)
            }
            None => encode_taken(show, None).map(Some),
        }
    }

    fn current(&mut self, show: u64) -> Option<&mut Receiving> {
        self.0.as_mut().filter(|current| current.show == show)
    }
}

fn encode_taken(show: u64, version: Option<u64>) -> Result<String, CodecError> {
    encode_notification(SPLASH_TAKEN, &SplashTaken { show, version })
}

/// The frames of a splash that a UI shows. Dropping it hides the splash.
pub struct SplashFeed(Feed);

enum Feed {
    Wire {
        queue: Arc<CallQueue>,
        show: u64,
        frames: flume::Receiver<SplashLines>,
    },
    #[cfg(debug_assertions)]
    Direct(Box<DirectSplash>),
}

impl SplashFeed {
    /// `None` when nobody is left to draw.
    pub(super) fn over_wire(queue: &Arc<CallQueue>, show: SplashShow) -> Option<Self> {
        let (frames, received) = flume::unbounded();
        let id = show.show;
        queue
            .send(PortMessage::Splash(SplashCall::Show { show, frames }))
            .then(|| {
                Self(Feed::Wire {
                    queue: Arc::clone(queue),
                    show: id,
                    frames: received,
                })
            })
    }

    #[cfg(debug_assertions)]
    pub(super) fn direct(host: EventHandle, show: SplashShow) -> Option<Self> {
        let mut splash = DirectSplash {
            host,
            painter: SplashPainter::new(show),
            answer: None,
            shown: ShownSplash::default(),
        };
        splash.ask();
        splash
            .answer
            .is_some()
            .then(|| Self(Feed::Direct(Box::new(splash))))
    }

    /// The next frame if it is there. Only then is another one drawn.
    pub fn take(&mut self) -> Option<SplashLines> {
        match &mut self.0 {
            Feed::Wire {
                queue,
                show,
                frames,
            } => {
                let lines = frames.try_recv().ok()?;
                queue.send(PortMessage::Splash(SplashCall::Taken { show: *show }));
                Some(lines)
            }
            #[cfg(debug_assertions)]
            Feed::Direct(splash) => splash.take(),
        }
    }

    /// No further frame can come.
    pub fn is_closed(&self) -> bool {
        match &self.0 {
            Feed::Wire { frames, .. } => frames.is_disconnected() && frames.is_empty(),
            #[cfg(debug_assertions)]
            Feed::Direct(splash) => splash.host.is_disconnected(),
        }
    }

    /// Blocks until the frame that is being drawn is there to take.
    #[cfg(debug_assertions)]
    pub fn wait_for_test(&mut self, timeout: Duration) {
        let Feed::Direct(splash) = &mut self.0 else {
            unreachable!("only a direct splash is waited for");
        };
        let Some(answer) = splash.answer.take() else {
            return;
        };
        let (reply, ready) = flume::bounded(1);
        match answer.recv_timeout(timeout) {
            Ok(frame) => reply.send(frame).expect("the receiver is here"),
            Err(flume::RecvTimeoutError::Disconnected) => {}
            Err(flume::RecvTimeoutError::Timeout) => panic!("the splash host did not answer"),
        }
        splash.answer = Some(ready);
    }
}

impl Drop for SplashFeed {
    fn drop(&mut self) {
        match &self.0 {
            Feed::Wire { queue, show, .. } => {
                queue.send(PortMessage::Splash(SplashCall::Hide { show: *show }));
            }
            #[cfg(debug_assertions)]
            Feed::Direct(_) => {}
        }
    }
}

/// Paints when the UI looks, for tests that answer the host's requests
/// themselves. Frames still pass the codec.
#[cfg(debug_assertions)]
struct DirectSplash {
    host: EventHandle,
    painter: SplashPainter,
    answer: Option<flume::Receiver<Option<SplashFrame>>>,
    shown: ShownSplash,
}

#[cfg(debug_assertions)]
impl DirectSplash {
    fn ask(&mut self) {
        if self.painter.wants_frame() {
            self.answer = self.painter.request(&self.host);
        }
    }

    fn take(&mut self) -> Option<SplashLines> {
        let answer = self.answer.as_ref().map(flume::Receiver::try_recv);
        if let Some(Err(flume::TryRecvError::Empty)) = answer {
            return None;
        }
        let lines = answer.and_then(Result::ok).and_then(|frame| {
            let update = self.painter.drawn(frame);
            let lines = self.shown.update(cross(&update).update);
            self.painter.taken(self.shown.version());
            lines
        });
        self.answer = None;
        self.ask();
        lines
    }
}

#[cfg(debug_assertions)]
fn cross(update: &SplashUpdate) -> SplashUpdate {
    let line = encode_notification(SPLASH_UPDATE, update).expect("a frame encodes");
    let Ok(Message::Notification(received)) = Message::decode(&line) else {
        panic!("a frame is a notification");
    };
    from_value(received.params).expect("a frame survives the codec")
}
