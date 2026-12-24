//! This phone as one of the user's devices, from one start to the next stop: its networking, and the
//! link to the machine that stands in for all others.

use std::{
    future::Future,
    sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use async_lock::Mutex;
use event_listener::Event;
use flume::{Receiver, Sender};
use futures_lite::FutureExt;
use makima_domain::LockExt;
use smol::Executor;
use ukai_net::{Address, ByteStream, Net, Options, Relay, Streams};
use ukai_protocol::NodeInfo;

use crate::{
    failure::Failure,
    peer,
    time::within,
    vault::{Kept, Vault, machines_to_try},
};

/// Nodes behind n0's relays may each be behind another one, and n0's servers know which.
const PUBLIC_RELAYS: &str = ".iroh.link";
/// How long a machine may take to answer before the next one is tried as well.
const HEAD_START: Duration = Duration::from_secs(3);
const NODE_BYTES: usize = 32;
const HEX: u32 = 16;
const BAD_NODE: &str = "not a machine's id";
const NO_MACHINE: &str = "no machine is known";

/// The link that everything uses until it breaks.
#[derive(Clone)]
pub(crate) struct Line {
    pub(crate) machine: String,
    pub(crate) streams: Streams,
    /// Closes with the link.
    over: Receiver<()>,
}

impl Line {
    fn is_over(&self) -> bool {
        self.over.is_disconnected()
    }
}

#[derive(Default)]
struct Slot {
    line: Option<Line>,
    /// Why the last try to get a line came to nothing.
    failure: Option<Failure>,
}

pub(crate) struct Phone {
    executor: Arc<Executor<'static>>,
    vault: Arc<Vault>,
    kept: Kept,
    net: StdMutex<Option<Arc<Net>>>,
    slot: Mutex<Slot>,
    /// How many tries came to nothing.
    failures: AtomicU64,
    network: Event,
    /// Dropped to end every try at once.
    stop: StdMutex<Option<Sender<()>>>,
    stopped: Receiver<()>,
}

impl Phone {
    /// Nothing is dialed before somebody needs a link.
    pub(crate) fn new(
        executor: Arc<Executor<'static>>,
        vault: Arc<Vault>,
        kept: Kept,
    ) -> Arc<Self> {
        let (stop, stopped) = flume::bounded(0);
        Arc::new(Self {
            executor,
            vault,
            kept,
            net: StdMutex::default(),
            slot: Mutex::default(),
            failures: AtomicU64::new(0),
            network: Event::new(),
            stop: StdMutex::new(Some(stop)),
            stopped,
        })
    }

    pub(crate) fn name(&self) -> &str {
        &self.kept.name
    }

    /// This phone's id as a node, once it is on the network.
    pub(crate) fn node(&self) -> Option<String> {
        let node = self.net.lock_unpoisoned().as_ref()?.address().node();
        Some(id_of(node))
    }

    /// Shows the ticket's secret to the machine that made it.
    pub(crate) async fn enroll(self: &Arc<Self>, secret: &str) -> Result<(), Failure> {
        self.unless_stopped(async {
            let mut slot = self.slot.lock().await;
            let net = self.net().await?;
            let line = self.dial(&net, &self.kept.first, Some(secret)).await?;
            slot.line = Some(line);
            Ok(())
        })
        .await
    }

    /// The line there is, or a new one to the first machine that answers.
    pub(crate) async fn line(self: &Arc<Self>) -> Result<Line, Failure> {
        self.unless_stopped(async {
            let failures = self.failures.load(Ordering::Acquire);
            let mut slot = self.slot.lock().await;
            if let Some(line) = slot.line.as_ref().filter(|line| !line.is_over()) {
                return Ok(line.clone());
            }
            slot.line = None;
            // Whoever waited for a try gets what came of it, and does not dial everybody again.
            if self.failures.load(Ordering::Acquire) != failures
                && let Some(failure) = &slot.failure
            {
                return Err(failure.clone());
            }
            // A dial into a network that is gone would only fail once its time is up.
            let dialed = anew_after(&self.network, || async {
                self.dial_any(&self.net().await?).await
            });
            match dialed.await {
                Ok(line) => {
                    slot.line = Some(line.clone());
                    Ok(line)
                }
                Err(failure) => {
                    slot.failure = Some(failure.clone());
                    self.failures.fetch_add(1, Ordering::Release);
                    Err(failure)
                }
            }
        })
        .await
    }

    /// A stream of its own, for one client connection.
    pub(crate) async fn open(self: &Arc<Self>) -> Result<ByteStream, Failure> {
        let line = self.line().await?;
        let opened = line.streams.open();
        self.unless_stopped(async {
            let stream = opened.recv_async().await.map_err(|_| Failure::Stopped)?;
            stream.map_err(Failure::other)
        })
        .await
    }

    async fn unless_stopped<T>(
        &self,
        work: impl Future<Output = Result<T, Failure>>,
    ) -> Result<T, Failure> {
        async {
            let _ = self.stopped.recv_async().await;
            Err(Failure::Stopped)
        }
        .or(work)
        .await
    }

    /// The first of the machines that answers. One that is slow gets a head start, and then the next
    /// is tried beside it.
    async fn dial_any(self: &Arc<Self>, net: &Arc<Net>) -> Result<Line, Failure> {
        let machines = match self.vault.kept() {
            Some(kept) if kept.key == self.kept.key => kept.machines,
            _ => self.kept.machines.clone(),
        };
        let mut machines = machines.into_iter().peekable();
        let (done, results) = flume::unbounded();
        let mut dials = Vec::new();
        let mut failed = 0;
        let mut silent = Vec::new();
        let mut last = None;
        loop {
            if let Some(machine) = machines.next() {
                let (phone, net, done) = (Arc::clone(self), Arc::clone(net), done.clone());
                dials.push(self.executor.spawn(async move {
                    let _ = done.send(phone.dial(&net, &machine, None).await);
                }));
            } else if failed == dials.len() {
                // What a machine said tells more than that others say nothing.
                return Err(last.unwrap_or(if dials.is_empty() {
                    Failure::Other(NO_MACHINE.to_owned())
                } else {
                    Failure::Silent(silent)
                }));
            }
            let result = if machines.peek().is_some() {
                within(HEAD_START, results.recv_async()).await
            } else {
                Some(results.recv_async().await)
            };
            match result {
                Some(Ok(Ok(line))) => {
                    // Another one may have come in at the same time.
                    for other in results.drain().flatten() {
                        other.streams.cut();
                    }
                    self.vault.update(self.kept.key, |kept| {
                        kept.machines.retain(|other| *other != line.machine);
                        kept.machines.insert(0, line.machine.clone());
                    });
                    return Ok(line);
                }
                Some(Ok(Err(failure))) if failure.is_final() => return Err(failure),
                Some(Ok(Err(failure))) => {
                    match failure {
                        Failure::Silent(machines) => silent.extend(machines),
                        said => last = Some(said),
                    }
                    failed += 1;
                }
                Some(Err(_)) => return Err(Failure::Stopped),
                None => {}
            }
        }
    }

    async fn dial(
        self: &Arc<Self>,
        net: &Net,
        machine: &str,
        secret: Option<&str>,
    ) -> Result<Line, Failure> {
        let node = node_bytes(machine).ok_or_else(|| Failure::Other(BAD_NODE.to_owned()))?;
        let places = self.places_of(machine);
        if !places.is_empty() {
            let address = Address::at(node, places);
            net.learn(address.ok_or_else(|| Failure::Other(BAD_NODE.to_owned()))?);
        }
        let dialed = net.dial(node).recv_async().await;
        let link = dialed
            .map_err(|_| Failure::Stopped)?
            .map_err(|error| Failure::dialing(error, machine))?;
        let greeted = peer::greet(&link, &self.kept.name, secret).await;
        greeted.map_err(|failure| match failure {
            Failure::HungUp => Failure::Silent(vec![machine.to_owned()]),
            other => other,
        })?;
        let (open, over) = flume::bounded(0);
        let line = Line {
            machine: machine.to_owned(),
            streams: link.streams.clone(),
            over,
        };
        let phone = Arc::clone(self);
        self.executor
            .spawn(async move {
                let known = || phone.vault.kept().map(|kept| kept.directory);
                let learn = |news| {
                    phone.vault.update(phone.kept.key, |kept| {
                        peer::merge(&mut kept.directory, news);
                    });
                };
                peer::gossip(link, || known().unwrap_or_default(), learn).await;
                drop(open);
            })
            .detach();
        Ok(line)
    }

    /// What the phone knows by itself of where a machine is.
    fn places_of(&self, machine: &str) -> Vec<&str> {
        let Kept {
            relay,
            direct,
            first,
            ..
        } = &self.kept;
        let is_first = machine == first;
        // Whoever runs a relay has all machines on it.
        let relay = relay.iter().filter(|relay| is_first || !is_public(relay));
        let direct = direct.iter().filter(|_| is_first);
        relay.chain(direct).map(String::as_str).collect()
    }

    /// Only for who has the slot. One that failed to start is not kept, so the next who needs it
    /// starts anew.
    async fn net(&self) -> Result<Arc<Net>, Failure> {
        let known = self.net.lock_unpoisoned().clone();
        if let Some(net) = known {
            return Ok(net);
        }
        let net = self.start().await?;
        *self.net.lock_unpoisoned() = Some(Arc::clone(&net));
        Ok(net)
    }

    async fn start(&self) -> Result<Arc<Net>, Failure> {
        let relay = match &self.kept.relay {
            Some(relay) if is_public(relay) => Relay::Public,
            Some(relay) => Relay::Custom(relay.clone()),
            None => Relay::Off,
        };
        let options = Options {
            secret: self.kept.key.0,
            discovery: relay == Relay::Public,
            relay,
            local_discovery: false,
            bind: None,
        };
        let started = smol::unblock(move || Net::start(options)).await;
        started.map(Arc::new).map_err(Failure::other)
    }

    /// Remembers where else to turn when the machine of the line is away.
    pub(crate) fn learn(&self, nodes: &[NodeInfo]) {
        self.vault.update(self.kept.key, |kept| {
            let machines = machines_to_try(&kept.machines, nodes);
            if !machines.is_empty() {
                kept.machines = machines;
            }
        });
    }

    pub(crate) fn network_changed(&self) {
        if let Some(net) = self.net.lock_unpoisoned().as_ref() {
            net.network_changed();
        }
        self.network.notify(usize::MAX);
    }

    /// Ends every link and try, for good.
    pub(crate) async fn close(&self) {
        self.stop.lock_unpoisoned().take();
        let line = self.slot.lock().await.line.take();
        if let Some(line) = line {
            line.streams.cut();
        }
        let net = self.net.lock_unpoisoned().take();
        if let Some(net) = net {
            // A try that was just given up may still have it.
            smol::unblock(move || net.close()).await;
        }
    }
}

/// Drops the work and begins again whenever `event` happens.
async fn anew_after<F: Future>(event: &Event, mut work: impl FnMut() -> F) -> F::Output {
    loop {
        let happened = event.listen();
        let done = async { Some(work().await) }.or(async {
            happened.await;
            None
        });
        if let Some(done) = done.await {
            return done;
        }
    }
}

fn is_public(relay: &str) -> bool {
    let host = relay.split("://").nth(1).unwrap_or_default();
    let host = host.split(['/', ':']).next().unwrap_or_default();
    host.trim_end_matches('.').ends_with(PUBLIC_RELAYS)
}

pub(crate) fn id_of(node: [u8; NODE_BYTES]) -> String {
    node.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn node_bytes(id: &str) -> Option<[u8; NODE_BYTES]> {
    if id.len() != 2 * NODE_BYTES || !id.is_ascii() {
        return None;
    }
    let mut bytes = [0; NODE_BYTES];
    for (index, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&id[2 * index..2 * index + 2], HEX).ok()?;
    }
    Some(bytes)
}

#[cfg(test)]
mod tests {
    use std::future::pending;

    use smol::block_on;
    use test_case::test_case;

    use super::*;

    #[test_case("https://euc1-1.relay.n0.iroh.link./", true ; "of_n0")]
    #[test_case("https://relay.example.org/", false ; "of_somebody_else")]
    #[test_case("https://relay.example.org/.iroh.link", false ; "only_in_the_path")]
    #[test_case("http://127.0.0.1:3340/", false ; "with_a_port")]
    fn only_machines_behind_public_relays_are_looked_up(relay: &str, expected: bool) {
        assert_eq!(is_public(relay), expected);
    }

    #[test]
    fn work_that_hangs_begins_again_after_the_event() {
        let event = Event::new();
        let mut tries = 0;
        let work = anew_after(&event, || {
            tries += 1;
            let is_first = tries == 1;
            let event = &event;
            async move {
                if is_first {
                    event.notify(usize::MAX);
                    pending::<()>().await;
                }
            }
        });
        block_on(work);
        assert_eq!(tries, 2);
    }
}
