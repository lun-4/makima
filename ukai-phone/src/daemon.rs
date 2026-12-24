//! What the daemon tells: machines, projects and threads, for as long as the core runs.

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use flume::Receiver;
use futures_lite::FutureExt;
use makima_protocol::rpc::{Message, RequestId, Response};
use serde::de::DeserializeOwned;
use smol::Timer;
use ukai_protocol::{Asks, EVENT, Event, Push, TransferState, ask};

use crate::{
    api::Contact,
    failure::Failure,
    hub::{Hub, Known},
    phone::Phone,
    time::{Pauses, now_ms},
    wire::Wire,
};

/// How long a link may take to show that it is alive after the phone woke up.
const ALIVE_LIMIT: Duration = Duration::from_secs(4);
const SILENT: &str = "the machine does not answer";
const HUNG_UP: &str = "the machine hung up";

/// Connects again whenever the link breaks, until this phone is turned away for good. `nudges` say
/// that now is a good time to look.
pub(crate) async fn run(hub: Arc<Hub>, phone: Arc<Phone>, nudges: Receiver<()>) {
    hub.set_contact(Some(Contact::Connecting));
    let mut pauses = Pauses::default();
    let mut lost_since = None;
    loop {
        let mut session = Session::new(&hub, &phone);
        let failure = match session.follow(&nudges).await {
            Err(failure) => failure,
            Ok(never) => match never {},
        };
        if session.is_up {
            pauses.worked();
            lost_since = None;
        }
        let reason = failure.to_string();
        if failure.is_final() {
            hub.set_contact(Some(Contact::Refused { reason }));
            return;
        }
        let since_ms = *lost_since.get_or_insert_with(now_ms);
        hub.set_contact(Some(Contact::Lost { since_ms, reason }));
        let pause = async {
            Timer::after(pauses.next()).await;
        };
        let nudge = async {
            let _ = nudges.recv_async().await;
        };
        pause.or(nudge).await;
    }
}

/// A list of the daemon. Changes that come while it is asked for are seen by asking once more.
#[derive(Default)]
struct List {
    asked: Option<i64>,
    is_stale: bool,
    is_known: bool,
}

impl List {
    async fn ask<T>(&mut self, wire: &mut Wire, asked: impl Asks<T>) -> Result<(), Failure> {
        if self.asked.is_some() {
            self.is_stale = true;
        } else {
            self.asked = Some(wire.ask_daemon(asked).await?);
        }
        Ok(())
    }

    /// The answer, if this is one to the list, and whether to ask again.
    fn hear<T: DeserializeOwned>(
        &mut self,
        response: &Response,
    ) -> Option<Result<(T, bool), Failure>> {
        let Some(RequestId::Number(id)) = response.id else {
            return None;
        };
        self.asked.take_if(|asked| *asked == id)?;
        self.is_known = true;
        let again = std::mem::take(&mut self.is_stale);
        let answer = response.clone().into_result();
        Some(answer.map(|list| (list, again)).map_err(Failure::from))
    }
}

enum Happening {
    Heard(Message),
    Direct(bool),
    Nudged,
    Late,
}

enum Never {}

struct Session<'a> {
    hub: &'a Hub,
    phone: &'a Arc<Phone>,
    nodes: List,
    projects: List,
    threads: List,
    machine: String,
    is_direct: bool,
    is_up: bool,
}

impl<'a> Session<'a> {
    fn new(hub: &'a Hub, phone: &'a Arc<Phone>) -> Self {
        Self {
            hub,
            phone,
            nodes: List::default(),
            projects: List::default(),
            threads: List::default(),
            machine: String::new(),
            is_direct: false,
            is_up: false,
        }
    }

    async fn follow(&mut self, nudges: &Receiver<()>) -> Result<Never, Failure> {
        self.hub.change(Known::forget_passing);
        let mut wire = Wire::open(self.phone).await?;
        let line = self.phone.line().await?;
        let node = self.phone.node().await;
        self.hub.change(|known| known.node = node);
        self.machine.clone_from(&line.machine);
        let directness = line.streams.directness();
        self.list_directory(&mut wire).await?;
        self.list_threads(&mut wire).await?;
        let mut late_at = None;
        loop {
            let late = async {
                match late_at {
                    Some(at) => Timer::at(at).await,
                    None => Timer::never().await,
                };
                Ok(Happening::Late)
            };
            let direct = async {
                let direct = directness.recv_async().await;
                direct
                    .map(Happening::Direct)
                    .map_err(|_| Failure::Other(HUNG_UP.to_owned()))
            };
            let nudged = async {
                match nudges.recv_async().await {
                    Ok(()) => Ok(Happening::Nudged),
                    Err(_) => Err(Failure::Stopped),
                }
            };
            let heard = async { wire.next().await.map(Happening::Heard) };
            match heard.or(direct).or(nudged).or(late).await? {
                Happening::Heard(message) => {
                    late_at = None;
                    self.hear(&mut wire, message).await?;
                }
                Happening::Direct(is_direct) => {
                    self.is_direct = is_direct;
                    self.tell_contact();
                }
                Happening::Nudged => {
                    self.nodes.ask(&mut wire, ask::ListNodes {}).await?;
                    late_at.get_or_insert_with(|| Instant::now() + ALIVE_LIMIT);
                }
                Happening::Late => {
                    line.streams.cut();
                    return Err(Failure::Other(SILENT.to_owned()));
                }
            }
        }
    }

    fn tell_contact(&mut self) {
        self.is_up |= self.nodes.is_known && self.projects.is_known && self.threads.is_known;
        if self.is_up {
            self.hub.set_contact(Some(Contact::Connected {
                machine: self.machine.clone(),
                direct: self.is_direct,
            }));
        }
    }

    async fn list_directory(&mut self, wire: &mut Wire) -> Result<(), Failure> {
        self.nodes.ask(wire, ask::ListNodes {}).await?;
        self.projects.ask(wire, ask::ListProjects {}).await
    }

    async fn list_threads(&mut self, wire: &mut Wire) -> Result<(), Failure> {
        self.threads.ask(wire, ask::ListThreads {}).await
    }

    async fn hear(&mut self, wire: &mut Wire, message: Message) -> Result<(), Failure> {
        match message {
            Message::Response(response) => self.hear_answer(wire, &response).await,
            Message::Notification(notice) if notice.method == EVENT => {
                match serde_json::from_value(notice.params) {
                    Ok(event) => self.hear_event(wire, event).await,
                    Err(error) => {
                        tracing::debug!(%error, "an event of the daemon is unknown");
                        Ok(())
                    }
                }
            }
            Message::Notification(_) | Message::Request(_) => Ok(()),
        }
    }

    async fn hear_answer(&mut self, wire: &mut Wire, response: &Response) -> Result<(), Failure> {
        if let Some(answer) = self.nodes.hear::<Vec<_>>(response) {
            let (nodes, again) = answer?;
            self.phone.learn(&nodes);
            self.hub.change(|known| known.nodes = nodes);
            if again {
                self.nodes.ask(wire, ask::ListNodes {}).await?;
            }
        } else if let Some(answer) = self.projects.hear(response) {
            let (projects, again) = answer?;
            self.hub.change(|known| known.projects = projects);
            if again {
                self.projects.ask(wire, ask::ListProjects {}).await?;
            }
        } else if let Some(answer) = self.threads.hear(response) {
            let (threads, again) = answer?;
            self.hub.change(|known| known.threads = threads);
            if again {
                self.threads.ask(wire, ask::ListThreads {}).await?;
            }
        }
        self.tell_contact();
        Ok(())
    }

    async fn hear_event(&mut self, wire: &mut Wire, event: Event) -> Result<(), Failure> {
        match event {
            Event::DirectoryChanged => {
                self.list_directory(wire).await?;
                // A folder may be gone, or back.
                self.list_threads(wire).await
            }
            Event::ThreadsChanged => self.list_threads(wire).await,
            Event::RestartNeeded { message } => {
                self.hub.change(|known| known.warning = Some(message));
                Ok(())
            }
            Event::Push(Push {
                title,
                body,
                thread,
            }) => {
                let text = body.map_or_else(|| title.clone(), |body| format!("{title}: {body}"));
                self.hub
                    .notice(text, false, thread.map(|thread| thread.thread));
                Ok(())
            }
            Event::PluginsChanged => Ok(()),
            Event::Transfer {
                project,
                machine,
                state,
                ..
            } => {
                self.hub
                    .change(|known| known.transfer(project, machine, &state));
                match state {
                    TransferState::Copying { .. } => return Ok(()),
                    TransferState::Copied { .. } => {}
                    TransferState::Failed { message } => {
                        let text = format!("The copy failed: {message}");
                        self.hub.notice(text, true, None);
                    }
                }
                self.list_directory(wire).await
            }
        }
    }
}
