//! This phone as one of the user's devices, from one start to the next stop: its networking, and the
//! link to the machine that stands in for all others.

use std::{
    future::Future,
    mem,
    sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicU64, Ordering},
    },
};

use async_lock::Mutex;
use flume::{Receiver, Sender};
use futures_lite::FutureExt;
use makima_domain::LockExt;
use smol::Executor;
use ukai_net::{Address, ByteStream, Net, Options, Relay, Streams};
use ukai_protocol::NodeInfo;

use crate::{
    failure::Failure,
    peer,
    vault::{Kept, Vault, machines_to_try},
};

/// Nodes behind n0's relays may each be behind another one, and n0's servers know which.
const PUBLIC_RELAYS: &str = ".iroh.link";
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
    net: Option<Arc<Net>>,
    line: Option<Line>,
    /// Why the last try to get a line came to nothing.
    failure: Option<Failure>,
}

pub(crate) struct Phone {
    executor: Arc<Executor<'static>>,
    vault: Arc<Vault>,
    kept: Kept,
    slot: Mutex<Slot>,
    /// How many tries came to nothing.
    failures: AtomicU64,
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
            slot: Mutex::default(),
            failures: AtomicU64::new(0),
            stop: StdMutex::new(Some(stop)),
            stopped,
        })
    }

    pub(crate) fn name(&self) -> &str {
        &self.kept.name
    }

    /// This phone's id as a node, once it is on the network.
    pub(crate) async fn node(&self) -> Option<String> {
        let slot = self.slot.lock().await;
        let node = slot.net.as_ref()?.address().node();
        Some(node.iter().map(|byte| format!("{byte:02x}")).collect())
    }

    /// Shows the ticket's secret to the machine that made it.
    pub(crate) async fn enroll(self: &Arc<Self>, secret: &str) -> Result<(), Failure> {
        self.unless_stopped(async {
            let mut slot = self.slot.lock().await;
            let line = self.dial(&mut slot, &self.kept.first, Some(secret)).await?;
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
            match self.dial_any(&mut slot).await {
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

    async fn dial_any(self: &Arc<Self>, slot: &mut Slot) -> Result<Line, Failure> {
        let machines = match self.vault.kept() {
            Some(kept) if kept.key == self.kept.key => kept.machines,
            _ => self.kept.machines.clone(),
        };
        let mut last = Failure::Other(NO_MACHINE.to_owned());
        for machine in machines {
            match self.dial(slot, &machine, None).await {
                Ok(line) => {
                    self.vault.update(self.kept.key, |kept| {
                        kept.machines.retain(|other| *other != machine);
                        kept.machines.insert(0, machine);
                    });
                    return Ok(line);
                }
                Err(failure) if failure.is_final() => return Err(failure),
                Err(failure) => last = failure,
            }
        }
        Err(last)
    }

    async fn dial(
        self: &Arc<Self>,
        slot: &mut Slot,
        machine: &str,
        secret: Option<&str>,
    ) -> Result<Line, Failure> {
        let node = node_bytes(machine).ok_or_else(|| Failure::Other(BAD_NODE.to_owned()))?;
        let is_public = is_public(&self.kept.relay);
        let net = match &slot.net {
            Some(net) => Arc::clone(net),
            // One that failed is not kept, so the next who needs it starts anew.
            None => Arc::clone(slot.net.insert(self.start(is_public).await?)),
        };
        // Whoever runs a relay has all machines on it.
        if !is_public || machine == self.kept.first {
            net.learn(Address::behind(node, &self.kept.relay).map_err(Failure::other)?);
        }
        let dialed = net.dial(node).recv_async().await;
        let link = dialed
            .map_err(|_| Failure::Stopped)?
            .map_err(Failure::other)?;
        peer::greet(&link, &self.kept.name, secret).await?;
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
                        peer::merge(&mut kept.directory, news)
                    });
                };
                peer::gossip(link, || known().unwrap_or_default(), learn).await;
                drop(open);
            })
            .detach();
        Ok(line)
    }

    async fn start(&self, is_public: bool) -> Result<Arc<Net>, Failure> {
        let options = Options {
            secret: self.kept.key.0,
            relay: if is_public {
                Relay::Public
            } else {
                Relay::Custom(self.kept.relay.clone())
            },
            discovery: is_public,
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
        // While somebody dials, the lock is taken, and the dialing finds out by itself.
        if let Some(slot) = self.slot.try_lock()
            && let Some(net) = &slot.net
        {
            net.network_changed();
        }
    }

    /// Ends every link and try, for good.
    pub(crate) async fn close(&self) {
        self.stop.lock_unpoisoned().take();
        let Slot { net, line, .. } = mem::take(&mut *self.slot.lock().await);
        if let Some(line) = line {
            line.streams.cut();
        }
        smol::unblock(move || drop(net)).await;
    }
}

fn is_public(relay: &str) -> bool {
    let host = relay.split("://").nth(1).unwrap_or_default();
    let host = host.split(['/', ':']).next().unwrap_or_default();
    host.trim_end_matches('.').ends_with(PUBLIC_RELAYS)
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
    use test_case::test_case;

    use super::*;

    #[test_case("https://euc1-1.relay.n0.iroh.link./", true ; "of_n0")]
    #[test_case("https://relay.example.org/", false ; "of_somebody_else")]
    #[test_case("https://relay.example.org/.iroh.link", false ; "only_in_the_path")]
    #[test_case("http://127.0.0.1:3340/", false ; "with_a_port")]
    fn only_machines_behind_public_relays_are_looked_up(relay: &str, expected: bool) {
        assert_eq!(is_public(relay), expected);
    }
}
