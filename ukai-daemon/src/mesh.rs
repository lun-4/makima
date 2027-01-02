//! Links to other nodes: who may connect, enrollment, and keeping directories the same.

use std::{
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering as AtomicOrdering},
    },
    time::Duration,
};

use futures_lite::{FutureExt, future::pending};
use makima_domain::LockExt;
use makima_store_remote::protocol::generate_token;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use smol::{LocalExecutor, Timer};
use thiserror::Error;
use ukai_directory::{Body, Choices, Digest, Entry, Key, Node, NodeId, SignedEntry};
use ukai_net::{Address, ByteStream, Link, Net, NetError, Streams, TICKET_SECRET_CHARS, Ticket};
use ukai_plugins::contracts::{Version, crossing};
use ukai_protocol::{Event, Invitation, NodeInfo, RevocationImpact};

use crate::{
    qr::qr,
    server::Clients,
    state::{CUT_OFF, State, StateError},
};

/// Of what nodes ask each other, and of how one comes in. Nodes of other versions still greet each
/// other and keep their directories the same, or a machine that was not updated would go on trusting
/// one that was revoked. So [`Peer`] stays as it is, and may only get more.
///
/// 2: a node says whose ticket it came in with.
/// 3: what is signed has a prefix, and what a phone writes counts for nobody.
/// 4: every node signs what it is, and a digest has the hash of every entry.
const PEER_PROTOCOL_VERSION: u32 = 4;
/// Those before cannot check a single entry of the others.
const OLDEST_PEER_PROTOCOL_VERSION: u32 = 4;
pub const TICKET_LIFETIME: Duration = Duration::from_secs(600);
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(20);

pub const REVOKED: &str = "this node was revoked";
/// What a machine that was revoked by mistake does.
pub const NEW_KEY: &str = "It comes back only with a new key. Stop `makima ukai daemon` here, move ukai.db aside to keep it, for example to ukai.db.revoked in the same folder (~/.local/state/ukai/ on Linux and macOS), start the daemon again and enroll anew. The new ukai.db has a new key, and does not know which sessions were threads here, the phones and browsers that were added, what plugins kept, or which folders ukai made, so ukai never deletes those. The old file keeps all of it";
pub const NOT_ENROLLED: &str = "this node is not enrolled here; it needs a new ticket";
pub const TOO_OLD: &str =
    "this version of ukai is too old for the other machine; update it, then enroll again";
pub const NO_MACHINE: &str = "a phone cannot let anybody in";
pub const NO_KIND: &str =
    "the device did not sign whether it is a phone; update makima or the app there";
pub const BAD_SECRET: &str = "the enrollment ticket was used or has expired";
pub const PHONE_TICKET: &str = "that code is for a phone; on a machine, run the command `makima ukai enroll` of the invitation";
pub const MACHINE_TICKET: &str =
    "that code is for a machine; on a phone, scan the QR code of the invitation";

#[derive(Debug, Error)]
pub enum MeshError {
    #[error("that is no enrollment ticket, or one of another version of ukai")]
    BadTicket,
    #[error("a node cannot enroll with itself")]
    OwnTicket,
    #[error("the other node refused: {0}")]
    Refused(String),
    #[error("the other node refused: {REVOKED}. {NEW_KEY}")]
    Revoked,
    #[error("the other node speaks another version of ukai; update one of them")]
    Unreadable,
    #[error("{0} has an older version of ukai; update makima there")]
    TheyAreOlder(String),
    #[error("{0} has an older version of ukai; update makima there, then enroll it again")]
    TheyAreTooOld(String),
    #[error("this machine has an older version of ukai than {0}; update makima here")]
    WeAreOlder(String),
    #[error(
        "{node} speaks version {} of ukai/{contract} and this machine {}; update one of them",
        .theirs.major, .ours.major
    )]
    Contract {
        node: String,
        contract: String,
        theirs: Version,
        ours: Version,
    },
    #[error("the other node went away")]
    Closed,
    #[error("no node {0}")]
    UnknownNode(String),
    #[error("{0} is offline")]
    Offline(String),
    #[error("{0} only shows threads and runs none")]
    ClientOnly(String),
    #[error(transparent)]
    Net(#[from] NetError),
    #[error(transparent)]
    State(#[from] StateError),
}

/// What nodes say to each other. Each side says hello, then welcomes or refuses the other. Nothing
/// about the directory is said before both were welcomed.
#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Peer {
    Hello {
        version: u32,
        name: String,
        /// Proves that the newcomer holds a ticket of the other node.
        secret: Option<String>,
        /// The contracts that other nodes may use. One that is not named is at its first version.
        #[serde(default)]
        contracts: Contracts,
        /// What the sender signed that it is, as in [`Body::Kind`]. Whoever lets it in keeps that.
        #[serde(default)]
        kind: Option<SignedEntry>,
    },
    Welcome {},
    Refused {
        reason: String,
    },
    /// What the sender has, answered with the entries it lacks.
    Digest {
        #[serde(deserialize_with = "known_keys")]
        digest: Digest,
    },
    Entries {
        entries: Vec<SignedEntry>,
    },
    /// Of a newer version.
    #[serde(other)]
    Unknown,
}

/// A newer node may have entries about things that this one does not know, and gets none of those.
fn known_keys<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Digest, D::Error> {
    let all = Vec::<Value>::deserialize(deserializer)?.into_iter();
    Ok(all
        .filter_map(|entry| serde_json::from_value(entry).ok())
        .collect())
}

type Outgoing = flume::Sender<String>;
type Contracts = BTreeMap<String, Version>;

fn send(link: &Outgoing, message: &Peer) -> bool {
    match serde_json::to_string(message) {
        Ok(line) => link.try_send(line + "\n").is_ok(),
        Err(error) => {
            tracing::error!(%error, "peer message not encoded");
            false
        }
    }
}

async fn receive(link: &flume::Receiver<String>) -> Result<Peer, MeshError> {
    let line = link.recv_async().await.map_err(|_| MeshError::Closed)?;
    serde_json::from_str(&line).map_err(|_| MeshError::Unreadable)
}

/// `None` if it is ours.
fn other_version(theirs: u32, name: &str) -> Option<MeshError> {
    match theirs.cmp(&PEER_PROTOCOL_VERSION) {
        _ if theirs < OLDEST_PEER_PROTOCOL_VERSION => {
            Some(MeshError::TheyAreTooOld(name.to_owned()))
        }
        Ordering::Less => Some(MeshError::TheyAreOlder(name.to_owned())),
        Ordering::Equal => None,
        Ordering::Greater => Some(MeshError::WeAreOlder(name.to_owned())),
    }
}

/// Whether `node` signed that it is a phone, if `kind` is what it signed.
fn said_kind(node: NodeId, kind: &SignedEntry) -> Option<bool> {
    match kind.verify().ok()? {
        Entry {
            key: Key::Kind,
            body: Body::Kind { client_only },
            author,
            ..
        } if author == node => Some(client_only),
        _ => None,
    }
}

fn refuse(link: &Link, reason: &str) -> MeshError {
    let reason = reason.to_owned();
    send(
        &link.outgoing,
        &Peer::Refused {
            reason: reason.clone(),
        },
    );
    MeshError::Refused(reason)
}

struct Connected {
    node: NodeId,
    /// With another one than ours, the link only keeps the directories the same.
    version: u32,
    outgoing: Outgoing,
    streams: Streams,
    contracts: Contracts,
    /// Dropped with this record, which ends the link at once.
    _open: flume::Sender<()>,
}

impl Connected {
    fn is_understood(&self) -> bool {
        self.version == PEER_PROTOCOL_VERSION
    }
}

/// What a node said of itself before it was welcomed.
struct Greeted {
    version: u32,
    contracts: Contracts,
}

/// A link that is still to be greeted. Links of an enrollment report back.
pub(crate) struct Arrival {
    link: Link,
    secret: Option<String>,
    /// The node that had this one enroll, if it was another.
    asked_by: Option<NodeId>,
    report: Option<flume::Sender<Result<(), MeshError>>>,
}

/// An invitation: one secret that lets in a phone, and one that lets in a machine.
#[derive(Clone)]
struct Invited {
    expires_ms: u64,
    /// The node that had this one make it, if it was another. It is void without its trust.
    asked_by: Option<NodeId>,
    phone: String,
    machine: String,
    /// The node that used it. It may come again with it until it expires, as a link may break
    /// before the node heard that it was let in.
    taken_by: Option<NodeId>,
}

/// Invitations that did not expire, each under both of its secrets. Whichever is used spends both,
/// for every node but the one that used it.
#[derive(Default)]
struct Tickets(BTreeMap<String, Invited>);

impl Tickets {
    fn add(&mut self, invited: Invited, now: u64) {
        self.0.retain(|_, invited| invited.expires_ms > now);
        self.give_back(invited);
    }

    /// Takes the whole invitation of `secret` for `node`, if it is `good` and lets in what the
    /// newcomer signed that it is. One that lets in the other kind stays as it was. Gives the
    /// invitation as it was before, for [`Self::give_back`].
    fn take(
        &mut self,
        secret: &str,
        node: NodeId,
        client_only: bool,
        good: impl FnOnce(&Invited) -> bool,
    ) -> Result<Invited, &'static str> {
        let invited = self.0.get(secret).ok_or(BAD_SECRET)?;
        if invited.taken_by.is_some_and(|taker| taker != node) {
            return Err(BAD_SECRET);
        }
        let is_good = good(invited);
        let lets_in_a_phone = invited.phone == secret;
        // What the device signs is up to whoever holds the code. What the code is for is not.
        if is_good && lets_in_a_phone != client_only {
            return Err(if lets_in_a_phone {
                PHONE_TICKET
            } else {
                MACHINE_TICKET
            });
        }
        let invited = self.0.remove(secret).ok_or(BAD_SECRET)?;
        self.0.remove(&invited.phone);
        self.0.remove(&invited.machine);
        if !is_good {
            return Err(BAD_SECRET);
        }
        self.give_back(Invited {
            taken_by: Some(node),
            ..invited.clone()
        });
        Ok(invited)
    }

    /// Puts an invitation back as it was.
    fn give_back(&mut self, invited: Invited) {
        for secret in [&invited.phone, &invited.machine] {
            self.0.insert(secret.clone(), invited.clone());
        }
    }
}

/// A stream that a node opened, and which node that was.
type AskOf = (NodeId, ByteStream);

pub(crate) struct Mesh {
    state: Arc<State>,
    clients: Arc<Clients>,
    net: Net,
    connected: Mutex<Vec<Connected>>,
    tickets: Arc<Mutex<Tickets>>,
    arrivals: (flume::Sender<Arrival>, flume::Receiver<Arrival>),
    /// Streams that welcomed nodes opened.
    asks: (flume::Sender<AskOf>, flume::Receiver<AskOf>),
    /// Nodes that a link was just made to.
    joined: (flume::Sender<NodeId>, flume::Receiver<NodeId>),
    redial: Duration,
    /// Where phones find the web client.
    phone_page: Option<String>,
    /// See [`Self::set_reachable`].
    unreachable: AtomicBool,
}

impl Mesh {
    pub(crate) fn new(
        state: Arc<State>,
        clients: Arc<Clients>,
        net: Net,
        redial: Duration,
        phone_page: Option<String>,
    ) -> Self {
        Self {
            state,
            clients,
            net,
            connected: Mutex::default(),
            tickets: Arc::default(),
            arrivals: flume::unbounded(),
            asks: flume::unbounded(),
            joined: flume::unbounded(),
            redial,
            phone_page,
            unreachable: AtomicBool::new(false),
        }
    }

    /// Behaves as if the network was gone, until it is back.
    #[cfg(debug_assertions)]
    pub(crate) fn set_reachable(&self, reachable: bool) {
        let mut connected = self.connected.lock_unpoisoned();
        self.unreachable.store(!reachable, AtomicOrdering::Release);
        if !reachable {
            for link in connected.drain(..) {
                link.streams.cut();
            }
        }
    }

    pub(crate) fn address(&self) -> Address {
        self.net.address()
    }

    #[cfg(debug_assertions)]
    pub(crate) fn learn(&self, address: Address) {
        self.net.learn(address);
    }

    /// Streams that other nodes open once they are welcome.
    pub(crate) fn asks(&self) -> flume::Receiver<AskOf> {
        self.asks.1.clone()
    }

    /// Nodes that came online.
    pub(crate) fn joined(&self) -> flume::Receiver<NodeId> {
        self.joined.1.clone()
    }

    /// Ends every link and stream, for good.
    pub(crate) fn close(&self) {
        self.net.close();
    }

    /// Whether it can be asked for anything.
    pub(crate) fn is_online(&self, node: NodeId) -> bool {
        self.connected
            .lock_unpoisoned()
            .iter()
            .any(|link| link.node == node && link.is_understood())
    }

    /// Looks at the newest link to a node that speaks our version, or tells why there is none.
    fn reach<T>(&self, node: NodeId, look: impl Fn(&Connected) -> T) -> Result<T, MeshError> {
        let version = {
            let connected = self.connected.lock_unpoisoned();
            let mut links = connected.iter().rev().filter(|link| link.node == node);
            let newest = links.clone().next();
            if let Some(link) = links.find(|link| link.is_understood()) {
                return Ok(look(link));
            }
            newest.map(|link| link.version)
        };
        let name = self.name(node);
        let other = version.and_then(|version| other_version(version, &name));
        Err(other.unwrap_or(MeshError::Offline(name)))
    }

    pub(crate) fn name(&self, node: NodeId) -> String {
        match self.state.directory().get(&Key::Node { node }) {
            Some(Body::Node(entry)) => entry.name.clone(),
            _ => node.to_string(),
        }
    }

    pub(crate) fn is_client_only(&self, node: NodeId) -> bool {
        self.state.directory().is_phone(node)
    }

    /// Opens a stream to a node. Blocks until it is open.
    pub(crate) fn open(&self, node: NodeId) -> Result<ByteStream, MeshError> {
        if self.is_client_only(node) {
            return Err(MeshError::ClientOnly(self.name(node)));
        }
        let streams = self.reach(node, |link| link.streams.clone())?;
        Ok(streams.open().recv().map_err(|_| NetError::Stopped)??)
    }

    /// Whether this node and `node`, which is online, understand each other about a contract.
    pub(crate) fn check_contract(&self, node: NodeId, contract: &str) -> Result<(), MeshError> {
        let theirs = self.reach(node, |link| link.contracts.get(contract).copied())?;
        let first = Version { major: 1, minor: 0 };
        let theirs = theirs.unwrap_or(first);
        let ours = crossing().get(contract).copied().unwrap_or(first);
        if ours.works_with(theirs) {
            return Ok(());
        }
        Err(MeshError::Contract {
            node: self.name(node),
            contract: contract.to_owned(),
            theirs,
            ours,
        })
    }

    pub(crate) fn nodes(&self) -> Vec<NodeInfo> {
        let mut online = BTreeSet::new();
        let mut others = BTreeMap::new();
        for link in &*self.connected.lock_unpoisoned() {
            if link.is_understood() {
                online.insert(link.node);
            } else {
                others.insert(link.node, link.version);
            }
        }
        let directory = self.state.directory();
        let known: BTreeMap<NodeId, &Node> = directory
            .live()
            .filter_map(|(key, body)| match (key, body) {
                (Key::Node { node }, Body::Node(entry)) => Some((*node, entry)),
                _ => None,
            })
            .collect();
        // Also one that was not heard of yet, or nobody could see whom this node trusts.
        directory
            .trusted()
            .map(|node| {
                let entry = known.get(&node);
                let name = entry.map_or_else(|| node.to_string(), |entry| entry.name.clone());
                let is_this = node == self.state.node;
                let is_online = is_this || online.contains(&node);
                let version = others.get(&node).filter(|_| !is_online);
                let problem = version.and_then(|version| other_version(*version, &name));
                let problem = problem.map(|problem| problem.to_string());
                let cut_off = (is_this && directory.is_cut_off()).then(|| CUT_OFF.to_owned());
                NodeInfo {
                    id: node.to_string(),
                    name,
                    online: is_online,
                    this: is_this,
                    client_only: directory.is_phone(node),
                    problem: problem.or(cut_off),
                }
            })
            .collect()
    }

    /// Serves links, redials nodes that are away, and spreads what this node writes.
    pub(crate) async fn run(&self) {
        let executor = LocalExecutor::new();
        let accept = async {
            while let Ok(link) = self.net.links().recv_async().await {
                let _ = self.arrivals.0.send(Arrival {
                    link,
                    secret: None,
                    asked_by: None,
                    report: None,
                });
            }
        };
        let greet = async {
            while let Ok(arrival) = self.arrivals.1.recv_async().await {
                executor.spawn(self.serve(arrival)).detach();
            }
        };
        let spread = async {
            while let Ok(entries) = self.state.written.recv_async().await {
                self.spread(&entries, None);
            }
        };
        let redial = async {
            loop {
                self.redial_missing();
                Timer::after(self.redial).await;
            }
        };
        let all = async {
            futures_lite::future::zip(
                futures_lite::future::zip(accept, greet),
                futures_lite::future::zip(spread, redial),
            )
            .await;
        };
        executor.run(all).await;
    }

    fn redial_missing(&self) {
        if self.unreachable.load(AtomicOrdering::Acquire) {
            return;
        }
        let linked: BTreeSet<NodeId> = self
            .connected
            .lock_unpoisoned()
            .iter()
            .map(|link| link.node)
            .collect();
        let missing: Vec<NodeId> = self
            .nodes()
            .into_iter()
            .filter(|node| !node.this && !node.client_only)
            .filter_map(|node| NodeId::try_from(node.id).ok())
            .filter(|node| !linked.contains(node))
            .collect();
        for node in missing {
            let dialed = self.net.dial(*node.as_bytes());
            let arrivals = self.arrivals.0.clone();
            smol::spawn(async move {
                if let Ok(Ok(link)) = dialed.recv_async().await {
                    let _ = arrivals.send(Arrival {
                        link,
                        secret: None,
                        asked_by: None,
                        report: None,
                    });
                }
            })
            .detach();
        }
    }

    async fn serve(&self, arrival: Arrival) {
        let Arrival {
            link,
            secret,
            asked_by,
            report,
        } = arrival;
        if self.unreachable.load(AtomicOrdering::Acquire) {
            return link.streams.cut();
        }
        let node = NodeId::from_bytes(link.peer);
        let greeted = self.greet(node, &link, secret, asked_by).or(async {
            Timer::after(HANDSHAKE_TIMEOUT).await;
            Err(MeshError::Closed)
        });
        let greeted = greeted.await;
        if let Err(error) = &greeted {
            tracing::info!(%node, %error, "link refused");
        }
        let is_understood = matches!(&greeted, Ok(it) if it.version == PEER_PROTOCOL_VERSION);
        let (open, closed) = flume::bounded(0);
        let connected = greeted.and_then(|greeted| {
            let Greeted { version, contracts } = greeted;
            let connected = Connected {
                node,
                version,
                outgoing: link.outgoing.clone(),
                streams: link.streams.clone(),
                contracts,
                _open: open,
            };
            self.connect(connected)
        });
        let welcome = connected.is_ok();
        if let Some(report) = report {
            let _ = report.send(connected);
        }
        if !welcome {
            return;
        }
        let digest = self.state.directory().digest();
        send(&link.outgoing, &Peer::Digest { digest });
        if !is_understood {
            tracing::info!(%node, "a node of another version only hears of the directory");
        } else if !self.is_client_only(node) {
            let _ = self.joined.0.send(node);
        }
        self.clients.broadcast(&Event::DirectoryChanged);
        let hear = async {
            loop {
                let forgotten = async {
                    let _ = closed.recv_async().await;
                    Err(MeshError::Closed)
                };
                let Ok(message) = forgotten.or(receive(&link.incoming)).await else {
                    break;
                };
                if !self.hear(message, &link.outgoing).await {
                    break;
                }
            }
        };
        let accepted = link.streams.accept();
        let take_streams = async {
            while let Ok(stream) = accepted.recv_async().await {
                if is_understood {
                    let _ = self.asks.0.send((node, stream));
                }
            }
            pending().await
        };
        hear.or(take_streams).await;
        self.connected
            .lock_unpoisoned()
            .retain(|other| !other.outgoing.same_channel(&link.outgoing));
        // Dropping the link would first wait until the node has read everything.
        if !self.state.directory().trusts(node) {
            link.streams.cut();
        }
        self.clients.broadcast(&Event::DirectoryChanged);
    }

    /// Records a link that both sides want, unless the node lost its trust while it was greeted.
    /// [`Self::spread`] cuts the links that are there once a revocation counts, and this looks under
    /// the same locks.
    fn connect(&self, link: Connected) -> Result<(), MeshError> {
        let directory = self.state.directory();
        let mut connected = self.connected.lock_unpoisoned();
        if self.unreachable.load(AtomicOrdering::Acquire) {
            link.streams.cut();
            return Err(MeshError::Closed);
        }
        if !directory.trusts(link.node) {
            link.streams.cut();
            return Err(MeshError::Refused(REVOKED.to_owned()));
        }
        connected.push(link);
        Ok(())
    }

    /// Ends well once both sides welcomed each other.
    async fn greet(
        &self,
        node: NodeId,
        link: &Link,
        secret: Option<String>,
        asked_by: Option<NodeId>,
    ) -> Result<Greeted, MeshError> {
        let enrolling = secret.is_some();
        send(
            &link.outgoing,
            &Peer::Hello {
                version: PEER_PROTOCOL_VERSION,
                name: self.state.name.clone(),
                secret,
                contracts: crossing(),
                kind: self.state.directory().kind_of(self.state.node).cloned(),
            },
        );
        let Peer::Hello {
            version,
            name,
            secret,
            contracts,
            kind,
        } = receive(&link.incoming).await?
        else {
            return Err(MeshError::Unreadable);
        };
        let newcomer = secret.is_some();
        if version < OLDEST_PEER_PROTOCOL_VERSION {
            refuse(link, TOO_OLD);
            return Err(MeshError::TheyAreTooOld(name));
        }
        let kind = kind.and_then(|kind| Some((said_kind(node, &kind)?, kind)));
        let is_phone = kind.as_ref().map(|(client_only, _)| *client_only);
        // It would be a machine for this one from then on. Others may know it as a phone, whatever it says.
        if enrolling && (is_phone != Some(false) || self.is_client_only(node)) {
            return Err(refuse(link, NO_MACHINE));
        }
        if (newcomer || enrolling)
            && let Some(error) = other_version(version, &name)
        {
            return Err(error);
        }
        if let Err(reason) = self
            .admit(node, name, kind.clone(), secret, enrolling)
            .await?
        {
            return Err(refuse(link, reason));
        }
        send(&link.outgoing, &Peer::Welcome {});
        match receive(&link.incoming).await? {
            Peer::Welcome {} => {
                if enrolling {
                    let state = Arc::clone(&self.state);
                    smol::unblock(move || {
                        kind.map_or(Ok(()), |(_, kind)| state.take_kind(kind))?;
                        state.anchor(node, asked_by)
                    })
                    .await?;
                }
                Ok(Greeted { version, contracts })
            }
            Peer::Refused { reason } if enrolling && reason == REVOKED => Err(MeshError::Revoked),
            Peer::Refused { reason } => Err(MeshError::Refused(reason)),
            Peer::Hello { .. } | Peer::Digest { .. } | Peer::Entries { .. } | Peer::Unknown => {
                Err(MeshError::Unreadable)
            }
        }
    }

    /// Lets a node in, or says why not. The inner error is what the other node is told. `kind` is
    /// what it signed that it is, read and as signed.
    async fn admit(
        &self,
        node: NodeId,
        name: String,
        kind: Option<(bool, SignedEntry)>,
        secret: Option<String>,
        enrolling: bool,
    ) -> Result<Result<(), &'static str>, StateError> {
        let (revoked, trusted) = {
            let directory = self.state.directory();
            (directory.is_revoked(node), directory.trusts(node))
        };
        if revoked {
            return Ok(Err(REVOKED));
        }
        let Some(secret) = secret else {
            // The ticket named this node. The newcomer trusts it for good once it was welcomed.
            return Ok(if trusted || enrolling {
                Ok(())
            } else {
                Err(NOT_ENROLLED)
            });
        };
        let Some((client_only, kind)) = kind else {
            return Ok(Err(NO_KIND));
        };
        let (state, tickets) = (Arc::clone(&self.state), Arc::clone(&self.tickets));
        // In one step, however the link ends: the ticket is spent only once the node is let in.
        let admitted = smol::unblock(move || {
            let now = (state.now)();
            let is_good = |invited: &Invited| {
                invited.expires_ms > now
                    && invited
                        .asked_by
                        .is_none_or(|asker| state.directory().trusts(asker))
            };
            let taken = tickets
                .lock_unpoisoned()
                .take(&secret, node, client_only, is_good);
            let invited = match taken {
                Ok(invited) => invited,
                Err(reason) => return Ok(Err(reason)),
            };
            // A machine that also signed that it is a phone counts as one everywhere from now on.
            let written = state.take_kind(kind).and_then(|()| {
                // One that was cut off, or never heard that it was let in, only comes back.
                if trusted {
                    return Ok(());
                }
                let entry = Node {
                    name,
                    introduced_by: state.node,
                    asked_by: invited.asked_by,
                };
                state.write(vec![(Key::Node { node }, Body::Node(entry))])
            });
            if written.is_err() {
                tickets.lock_unpoisoned().give_back(invited);
            }
            written.map(Ok)
        })
        .await;
        // It is a machine of the user now, also if it goes away before it has greeted us.
        self.clients.broadcast(&Event::DirectoryChanged);
        admitted
    }

    async fn hear(&self, message: Peer, from: &Outgoing) -> bool {
        match message {
            Peer::Digest { digest } => {
                let entries = self.state.directory().newer_than(&digest);
                send(from, &Peer::Entries { entries })
            }
            Peer::Entries { entries } => {
                let state = Arc::clone(&self.state);
                let news = match smol::unblock(move || state.accept(entries)).await {
                    Ok(news) => news,
                    Err(error) => {
                        tracing::error!(%error, "directory entries not stored");
                        return false;
                    }
                };
                if !news.is_empty() {
                    self.spread(&news, Some(from));
                    self.clients.broadcast(&Event::DirectoryChanged);
                }
                true
            }
            Peer::Unknown => true,
            Peer::Hello { .. } | Peer::Welcome { .. } | Peer::Refused { .. } => false,
        }
    }

    /// Passes entries on, then drops the links of nodes that nobody trusts any more.
    fn spread(&self, entries: &[SignedEntry], from: Option<&Outgoing>) {
        let message = Peer::Entries {
            entries: entries.to_vec(),
        };
        let directory = self.state.directory();
        self.connected.lock_unpoisoned().retain(|link| {
            if !directory.trusts(link.node) {
                link.streams.cut();
                return false;
            }
            from.is_some_and(|from| from.same_channel(&link.outgoing))
                || send(&link.outgoing, &message)
        });
        self.clients.cut_distrusted(&directory);
    }

    /// Makes a ticket for a machine and one for a phone, for another node if one asked. Whichever is
    /// used spends both. Blocks for a moment if no relay is known yet.
    pub(crate) fn invite(&self, asked_by: Option<NodeId>) -> Invitation {
        let address = self.net.address_with_relay();
        let [machine, phone] = [(); 2].map(|()| {
            let mut secret = generate_token();
            secret.truncate(TICKET_SECRET_CHARS);
            secret
        });
        let now = (self.state.now)();
        let invited = Invited {
            expires_ms: now + TICKET_LIFETIME.as_millis() as u64,
            asked_by,
            phone: phone.clone(),
            machine: machine.clone(),
            taken_by: None,
        };
        self.tickets.lock_unpoisoned().add(invited, now);
        let ticket = |secret| {
            let address = address.clone();
            Ticket { address, secret }.to_string()
        };
        let phone_ticket = ticket(phone);
        // Nobody but the page itself sees what is behind the `#`.
        let page = self.phone_page.as_ref();
        let url = page.map(|page| format!("{page}#{phone_ticket}"));
        Invitation {
            qr: qr(url.as_ref().unwrap_or(&phone_ticket)),
            ticket: ticket(machine),
            phone_ticket,
            url,
        }
    }

    /// Joins the mesh of the node that made the ticket, for another node if one asked. Blocks until
    /// it answered.
    pub(crate) fn enroll(&self, ticket: &str, asked_by: Option<NodeId>) -> Result<(), MeshError> {
        let Ticket { address, secret } = Ticket::find(ticket).ok_or(MeshError::BadTicket)?;
        let node = address.node();
        if node == *self.state.node.as_bytes() {
            return Err(MeshError::OwnTicket);
        }
        self.net.learn(address);
        let link = self
            .net
            .dial(node)
            .recv()
            .map_err(|_| NetError::Stopped)??;
        let (report, reported) = flume::bounded(1);
        let _ = self.arrivals.0.send(Arrival {
            link,
            secret: Some(secret),
            asked_by,
            report: Some(report),
        });
        reported.recv().map_err(|_| MeshError::Closed)?
    }

    pub(crate) fn node(&self, id: &str) -> Result<NodeId, MeshError> {
        NodeId::try_from(id.to_owned()).map_err(|_| MeshError::UnknownNode(id.to_owned()))
    }

    pub(crate) fn choices(
        &self,
        keep_nodes: &[String],
        decline_revocations: &[String],
    ) -> Result<Choices, MeshError> {
        let nodes = |ids: &[String]| -> Result<BTreeSet<NodeId>, MeshError> {
            ids.iter().map(|id| self.node(id)).collect()
        };
        Ok(Choices {
            keep_nodes: nodes(keep_nodes)?,
            decline_revocations: nodes(decline_revocations)?,
        })
    }

    pub(crate) fn impact(
        &self,
        id: &str,
        choices: &Choices,
    ) -> Result<RevocationImpact, MeshError> {
        let node = self.node(id)?;
        let impact = self.state.directory().impact(node, choices);
        let ids = |nodes: Vec<NodeId>| nodes.iter().map(ToString::to_string).collect();
        Ok(RevocationImpact {
            introduced: ids(impact.introduced),
            revoked: ids(impact.revoked),
        })
    }

    pub(crate) fn revoke(&self, id: &str, choices: &Choices) -> Result<(), MeshError> {
        Ok(self.state.revoke(self.node(id)?, choices)?)
    }
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;

    const PHONE: &str = "phone";
    const MACHINE: &str = "machine";
    const NOW: u64 = 0;
    const NEWCOMER: NodeId = NodeId::from_bytes([1; 32]);
    const OTHER: NodeId = NodeId::from_bytes([2; 32]);

    fn tickets() -> Tickets {
        let mut tickets = Tickets::default();
        let invited = Invited {
            expires_ms: NOW + 1,
            asked_by: None,
            phone: PHONE.to_owned(),
            machine: MACHINE.to_owned(),
            taken_by: None,
        };
        tickets.add(invited, NOW);
        tickets
    }

    fn good(_: &Invited) -> bool {
        true
    }

    #[test_case((PHONE, true), (MACHINE, false) ; "a_phone_first")]
    #[test_case((MACHINE, false), (PHONE, true) ; "a_machine_first")]
    fn whoever_comes_first_takes_the_whole_invitation(
        (first, first_is_phone): (&str, bool),
        (second, second_is_phone): (&str, bool),
    ) {
        let mut tickets = tickets();
        assert!(tickets.take(first, NEWCOMER, first_is_phone, good).is_ok());
        let refused = tickets.take(second, OTHER, second_is_phone, good).err();
        assert_eq!(refused, Some(BAD_SECRET));
    }

    #[test]
    fn a_code_for_the_other_kind_spends_nothing() {
        let mut tickets = tickets();
        assert_eq!(
            tickets.take(PHONE, NEWCOMER, false, good).err(),
            Some(PHONE_TICKET)
        );
        assert_eq!(
            tickets.take(MACHINE, NEWCOMER, true, good).err(),
            Some(MACHINE_TICKET)
        );
        assert!(tickets.take(MACHINE, NEWCOMER, false, good).is_ok());
    }

    #[test]
    fn an_invitation_that_is_given_back_lets_in_either_kind() {
        let mut tickets = tickets();
        let invited = tickets.take(PHONE, NEWCOMER, true, good).ok().unwrap();
        tickets.give_back(invited);
        assert!(tickets.take(MACHINE, OTHER, false, good).is_ok());
    }

    /// The link may have broken before it heard that it was let in.
    #[test]
    fn whoever_used_an_invitation_may_use_it_again_and_nobody_else() {
        let mut tickets = tickets();
        assert!(tickets.take(PHONE, NEWCOMER, true, good).is_ok());
        assert!(tickets.take(PHONE, NEWCOMER, true, good).is_ok());
        assert_eq!(
            tickets.take(PHONE, OTHER, true, good).err(),
            Some(BAD_SECRET)
        );
        let expired = |_: &Invited| false;
        assert_eq!(
            tickets.take(PHONE, NEWCOMER, true, expired).err(),
            Some(BAD_SECRET)
        );
        assert_eq!(
            tickets.take(PHONE, NEWCOMER, true, good).err(),
            Some(BAD_SECRET)
        );
    }
}
