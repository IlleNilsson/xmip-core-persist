//! How a Storage node accepts its connections (`net::accepting`): at most
//! so many at once, and of them at most so many in their handshake, each
//! handshake done within its deadline in all before a request is read
//! (`tls::bounded`), so a peer that connects and says nothing, or dribbles
//! a byte at a time, holds one place for a while and never the node's
//! threads; a connection past either count is closed as it is accepted,
//! and an accept that failed is asked again after a pause. Its bounds are
//! the Storage node's `[tuning] storage_connections`, `storage_handshakes`
//! and `storage_handshake` ([`LISTENER`] where it says nothing), per
//! cluster and per node (ADR-0031, amendment 2026-12-02).
//!
//! Until 2026-12-02 every connection accepted had a thread of its own before
//! TLS said who called, its handshake read inside the request loop, which
//! waits as long as the server runs, and a failed accept was asked again at
//! once: a peer saying nothing held a thread for good, enough of them the
//! node, and a machine out of handles spun (the outside review of
//! 2026-11-28, on unbounded accepts).

use std::io;
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use xcore::lock::Locked;

use net::accepting::{Counts, Limits, Refused};

use super::{Served, Serving, serve};

/// What bounds a Storage node's listener where `[tuning]` says nothing:
/// 1,024 connections, since a node holds one for each of its threads
/// asking at once — its receive, send and work pools, two a hardware
/// thread each — and so does every node of the cluster; 64 of them in
/// their handshake, since a node opens its connections one at a time as its
/// threads need them; and five seconds for a handshake in all, a node's
/// own wait on a Storage node (`[tuning] storage_timeout`).
pub const LISTENER: Limits = Limits {
    connections: 1024,
    handshakes: 64,
    handshake_within: Duration::from_secs(5),
};

/// What the accepting thread and its connections share: what is served,
/// the TLS it is served in, what it takes at once, whether it is stopping,
/// and the threads serving connections.
pub(super) struct Accepting {
    pub(super) serving: Arc<Serving>,
    pub(super) config: Arc<tls::ServerConfig>,
    pub(super) counts: Arc<Counts>,
    pub(super) stopping: Arc<AtomicBool>,
    pub(super) served: Served,
}

/// Each connection `accepted` takes served on a thread of its own, within
/// the counts, until the server stops.
pub(super) fn accept(
    accepted: impl FnMut() -> io::Result<(TcpStream, SocketAddr)>,
    accepting: &Accepting,
) {
    net::accepting::each(
        accepted,
        || accepting.stopping.load(Ordering::SeqCst),
        |(connection, peer)| {
            // Past a count: closed as it is dropped, the run said in the
            // Storage node's words (`refused`).
            let Ok(taken) = accepting.counts.take() else {
                return;
            };
            if connection.set_nodelay(true).is_err() {
                return;
            }
            let serving = Arc::clone(&accepting.serving);
            let config = Arc::clone(&accepting.config);
            let stopping = Arc::clone(&accepting.stopping);
            let Ok(thread) = std::thread::Builder::new()
                .name("xmip-storage-connection".to_string())
                .spawn(move || serve((connection, peer), taken, &config, &serving, &stopping))
            else {
                return;
            };
            let mut served = accepting.served.locked();
            served.retain(|thread| !thread.is_finished());
            served.push(thread);
        },
    );
}

/// What a Storage node says while it closes every connection past a count:
/// what its node publishes of its Xmip Storage (`<node>/storage`).
pub(super) fn refused(refused: Refused) -> String {
    let Refused { bound, most, .. } = refused;
    format!(
        "refusing: it takes {most} {bound} at once ([tuning] storage_{bound}), and closed every \
         connection past them since it last took one"
    )
}
