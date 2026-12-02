//! A Storage node serving Xmip Storage: every connection mutual TLS
//! through Xmip's own TLS (ADR-0063, amendment 2026-10-01), every request
//! answered by the operations of the databases behind it, a thread per
//! connection, synchronous, with no async runtime. It takes at most so many
//! connections at once, and so many of them in their handshake, each
//! handshake done within its deadline before a request is read
//! (`accepting`; ADR-0031, amendment 2026-12-02).
//!
//! The protocol inside the TLS is agreed in its handshake by its own
//! identifier, [`ALPN`] (RFC 7301), so a client that speaks something else
//! is refused before it says anything.
//!
//! **Every request is admitted before it is answered** (`authorize::plane`,
//! [`RULES`]): a certificate under the anchors proves a caller of the
//! cluster, and only one that authenticates a server — a node's, never a
//! person's, which authenticates a client alone (ADR-0034) — asks Xmip
//! Storage anything, the secrets' operations named apart; and only a
//! Storage node listed, by the certificate it presents, follows the primary
//! (`standby::proven`; ADR-0056, amendment 2026-11-24), a caller looked for
//! among those listed only once it proved a node (`admitted`; amendment
//! 2026-12-02). A person's
//! certificate, which reaches a node's operate listener, is refused here in
//! words and its connection closed.

use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;
use xcore::lock::Locked;

use authorize::plane;
use net::accepting::{Counts, Limits, Taken};

use super::XmipStorage;
use super::standby::{Follower, Standing, StorageNode};
use super::wire::{self, Answer, Request};
use crate::PersistError;
pub use accepting::LISTENER;
use accepting::{Accepting, accept, refused};
use admitted::{RULES, caller};
use answer::{ahead, answer, kept};
pub use counted::Peer;
use counted::{Asked, Peers};
pub use waiters::HOLD;
use waiters::Waiters;
use watched::Watched;

/// The application protocol a node and a Storage node agree in the TLS
/// handshake: this wire, its first version.
pub const ALPN: &[u8] = b"xmip-storage/1";

/// How long a stop waits on its own wake-up connection.
const WAKE: Duration = Duration::from_secs(1);

/// How often a connection waiting for its next request looks whether the
/// server is stopping; it looks before each read too, so a node asking
/// again as soon as it is answered never holds a stop (2026-11-12). A
/// request wakes it at once; this bounds only how long a stop waits for an
/// idle connection. A shutdown of the socket would not do it: Windows
/// leaves a blocked receive waiting until the peer closes, and a node keeps
/// its connections open. A standby waiting for its primary's next frame
/// looks as often (`standby::follow`), and so does a handshake in progress
/// (`tls::bounded`).
pub(crate) const WATCH: Duration = Duration::from_millis(50);

/// The most a write of an answer waits on a node that does not read it.
const WRITE: Duration = Duration::from_secs(30);

mod accepting;
mod admitted;
mod answer;
mod counted;
#[cfg(test)]
mod tests;
mod waiters;
mod watched;

/// The threads serving connections, so a stop can wait for each.
type Served = Arc<Mutex<Vec<JoinHandle<()>>>>;

/// A Storage node's server, running until it is stopped.
pub struct StorageServer {
    address: SocketAddr,
    peers: Arc<Peers>,
    waiters: Arc<Waiters>,
    counts: Arc<Counts>,
    stopping: Arc<AtomicBool>,
    accepting: Option<JoinHandle<()>>,
    served: Served,
}

impl StorageServer {
    /// Serve `storage` to every node that connects to `listener` and
    /// presents a certificate reaching `identity`'s anchors, presenting
    /// `identity`'s own.
    ///
    /// # Errors
    ///
    /// Where `identity` does not make a server configuration, or the
    /// listener's address cannot be read or its thread started.
    pub fn start(
        storage: Arc<dyn XmipStorage>,
        listener: TcpListener,
        identity: &tls::Identity,
    ) -> Result<Self, PersistError> {
        let serving = Serving {
            storage,
            node: None,
            peers: Arc::default(),
            waiters: Arc::default(),
        };
        Self::serving(serving, listener, identity)
    }

    /// Serve `node`, one Storage node of several, as [`StorageServer::start`]
    /// serves one: its operations while it is the primary, and to the other
    /// Storage nodes what it is now and, while primary, its writes
    /// (`super::standby`).
    ///
    /// # Errors
    ///
    /// As [`StorageServer::start`].
    pub fn several(
        node: &Arc<StorageNode>,
        listener: TcpListener,
        identity: &tls::Identity,
    ) -> Result<Self, PersistError> {
        let serving = Serving {
            storage: node.served(),
            node: Some(Arc::clone(node)),
            peers: Arc::default(),
            waiters: Arc::default(),
        };
        Self::serving(serving, listener, identity)
    }

    fn serving(
        serving: Serving,
        listener: TcpListener,
        identity: &tls::Identity,
    ) -> Result<Self, PersistError> {
        let peers = Arc::clone(&serving.peers);
        let waiters = Arc::clone(&serving.waiters);
        let failed = |reason: String| PersistError::engine("xmip-storage", reason);
        let config =
            tls::alpn::selecting(identity.server().map_err(|e| failed(e.message))?, &[ALPN]);
        let address = listener.local_addr().map_err(|e| failed(e.to_string()))?;
        let accepting = Accepting {
            serving: Arc::new(serving),
            config: Arc::new(config),
            counts: Arc::new(Counts::new(LISTENER)),
            stopping: Arc::new(AtomicBool::new(false)),
            served: Arc::default(),
        };
        let (counts, stopping) = (
            Arc::clone(&accepting.counts),
            Arc::clone(&accepting.stopping),
        );
        let served = Arc::clone(&accepting.served);
        let thread = std::thread::Builder::new()
            .name("xmip-storage-accept".to_string())
            // bounded: a listening Storage node waits as long as it runs; a stop wakes it
            .spawn(move || accept(|| listener.accept(), &accepting))
            .map_err(|e| failed(e.to_string()))?;
        Ok(Self {
            address,
            peers,
            waiters,
            counts,
            stopping,
            accepting: Some(thread),
            served,
        })
    }

    /// Where it listens.
    #[must_use]
    pub const fn address(&self) -> SocketAddr {
        self.address
    }

    /// What each node that called it wrote and took on, by the node its
    /// certificate was issued for, each counted from its answer: the
    /// traffic between nodes, measured where it passes (`counted`; ADR-0052,
    /// amendment 2026-11-11).
    #[must_use]
    pub fn peers(&self) -> Vec<Peer> {
        self.peers.counted()
    }

    /// Hold no node's wait on its queues longer than `most` from now on,
    /// answering it with none then, so its node asks again: the Storage
    /// node's `[tuning] storage_wait` ([`HOLD`] where it does not say).
    pub fn hold_waits(&self, most: Duration) {
        self.waiters.hold(most);
    }

    /// Bound it by `limits` from the next connection on: the Storage
    /// node's `[tuning] storage_connections`, `storage_handshakes` and
    /// `storage_handshake` ([`LISTENER`] where it does not say).
    pub fn limit(&self, limits: Limits) {
        self.counts.limit(limits);
    }

    /// What it says while it closes every connection past a count, since
    /// it last took one: what its node publishes of its Xmip Storage. None
    /// while it takes each.
    #[must_use]
    pub fn refusing(&self) -> Option<String> {
        self.counts.refusing().map(refused)
    }

    /// Stop: no connection accepted after, every one served ended, every
    /// thread it started finished.
    pub fn stop(mut self) {
        self.halt();
    }

    fn halt(&mut self) {
        if self.stopping.swap(true, Ordering::SeqCst) {
            return;
        }
        // Every wait held ends now, refused, so its node asks the next.
        self.waiters.stop();
        // The accept is woken by a connection of its own, knocked until it
        // has heard (`net::accepting`).
        if let Some(accepting) = self.accepting.take() {
            let address = self.address;
            let _ = net::accepting::woken(accepting, WAKE, || net::accepting::knock(address, WAKE));
        }
        let served = std::mem::take(&mut *self.served.locked());
        for thread in served {
            let _ = thread.join();
        }
    }
}

impl Drop for StorageServer {
    fn drop(&mut self) {
        self.halt();
    }
}

/// What a server serves: Xmip Storage's operations, and the Storage node
/// of several they are, where they are one.
struct Serving {
    storage: Arc<dyn XmipStorage>,
    node: Option<Arc<StorageNode>>,
    /// What each node that called it asked of it (`counted`).
    peers: Arc<Peers>,
    /// The waits on queues it holds, each ended by its token or as the
    /// server stops (`waiters`).
    waiters: Arc<Waiters>,
}

impl Serving {
    /// What it is now: a Storage node of several says, once it serves where
    /// it is succeeding its primary (`StorageNode::standing_asked`); one
    /// alone is the primary of no epoch, and hands its writes to nobody.
    fn standing(&self) -> Standing {
        self.node.as_ref().map_or(
            Standing {
                process: 0,
                primary: true,
                epoch: 0,
                history: 0,
                next: [1; super::standby::DATABASES],
                bootstrap: super::standby::Bootstrap::Ready,
            },
            |node| node.standing_asked(),
        )
    }

    /// Who follows it now: a primary of several's list; none for one alone
    /// or a standby.
    fn standbys(&self) -> Vec<Follower> {
        self.node
            .as_ref()
            .map_or_else(Vec::new, |node| node.followers())
    }
}

/// One connection, its handshake finished within `taken`'s deadline in
/// all and counted until it has, then one request after another until the
/// node hangs up or the server stops, each admitted by [`RULES`] before it
/// is read further; the connection counted until it ends. A standby asking
/// to follow is handed the primary's writes on it until either ends it.
fn serve(
    (connection, peer): (TcpStream, SocketAddr),
    taken: Taken,
    config: &Arc<tls::ServerConfig>,
    serving: &Serving,
    stopping: &AtomicBool,
) {
    let Taken {
        connection: _counted,
        handshake,
        within,
    } = taken;
    let Ok(mut guarded) = tls::server(connection, Arc::clone(config)) else {
        return;
    };
    let stopped = || stopping.load(Ordering::SeqCst);
    if tls::bounded::handshaken(&mut guarded, within, (WATCH, &stopped)).is_err() {
        return;
    }
    drop(handshake);
    let settled = guarded
        .sock
        .set_read_timeout(Some(WATCH))
        .and_then(|()| guarded.sock.set_write_timeout(Some(WRITE)));
    if settled.is_err() {
        return;
    }
    let mut watched = Watched { guarded, stopping };
    let mut proven = None;
    while let Ok(Some(request)) = wire::receive::<Request>(&mut watched) {
        // Read once the first request is, so a connection that asks
        // nothing is counted against no node.
        let ((who, standing), counted) = proven.get_or_insert_with(|| {
            let (who, standing) = caller(&watched.guarded);
            let counted = serving.peers.of(who.as_deref(), standing);
            ((who, standing), counted)
        });
        // Following the primary is a Storage node's alone, proven by the
        // certificate it presents, never by what it says (open problem 135),
        // and only a node is looked for among those listed (open problem 160).
        let (asking, place) = match (&request, &serving.node) {
            (Request::Follow(_), Some(node)) => {
                admitted::storage_node(&watched.guarded, node, *standing)
            }
            _ => (*standing, None),
        };
        if let Err(refused) = plane::admit(who.as_deref(), asking, request.operation(), RULES) {
            let refused = match request {
                Request::Follow(_) => admitted::refused_to_follow(&refused, *standing),
                _ => refused,
            };
            let _ = wire::send(&mut watched.guarded, &Answer::Failed(refused));
            return;
        }
        let kind = Asked::of(&request);
        let (answer, durable) = match request {
            Request::Standing => (Answer::Standing(serving.standing()), None),
            Request::Standbys => (Answer::Standbys(serving.standbys()), None),
            Request::Follow(asked) => {
                if let (Some(node), Some(place)) = (&serving.node, place) {
                    // The standby is the node its certificate names; where it
                    // connected from is evidence (`standby::followers`).
                    let standby = admitted::node(who.as_deref(), *standing);
                    let at = peer.to_string();
                    let standby = (standby.as_deref(), at.as_str());
                    node.ship(&mut watched.guarded, (&asked, place), (standby, stopping));
                    return;
                }
                let only = "this Storage node is the only one: it hands its writes to none";
                (Answer::Failed(only.into()), None)
            }
            Request::ClaimAhead(claim, lease) => ahead(serving.storage.as_ref(), &claim, lease),
            request => (
                answer(serving.storage.as_ref(), request, &serving.waiters),
                None,
            ),
        };
        // Counted from what it was answered, never as it was asked.
        if let Some(counted) = counted {
            counted.count(kind, &answer);
        }
        if wire::send(&mut watched.guarded, &answer).is_err() {
            return;
        }
        // A claim asked ahead: its second frame once it is durable here, or
        // why it is not, before the connection is read again (ADR-0018,
        // amendment 2026-11-12).
        if let Some(durable) = durable
            && wire::send(&mut watched.guarded, &kept(&durable)).is_err()
        {
            return;
        }
    }
}

#[cfg(test)]
impl StorageServer {
    /// How many waits on queues it holds now.
    pub(crate) fn waits_held(&self) -> usize {
        self.waiters.held()
    }
}
