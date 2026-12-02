//! A Storage node's listener held to its counts against peers that hold it
//! up rather than ask it anything (`accepting`; `net::fixture::holding`),
//! on a server of its own: a silent or a slow peer past the connections or
//! the handshakes it takes is closed as it is accepted, and said; a
//! handshake dribbled a byte at a time is cut at its deadline in all, not
//! read by read; a node is served while silent peers fill the handshakes
//! and are cut; a failed accept is asked again after a pause; and a stop
//! joins every connection it took, those in their handshake too, without
//! waiting out a deadline (the outside review of 2026-11-28, on unbounded accepts).

use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use net::accepting::{Counts, Limits};
use net::fixture::holding::{Dribbling, closed, silent};
use xcore::JourneyId;

use super::super::accepting::{Accepting, accept};
use super::super::{ALPN, LISTENER, Serving, StorageServer};
use super::{BOUND, node, storage};
use crate::storage::XmipStorage;
use crate::storage::authority::Authority;

/// How long a test waits on a peer the server holds to see it held.
const SHORT: Duration = Duration::from_millis(300);

/// A Storage node's server over Xmip Storage in memory, bounded by
/// `limits`, and the authority its certificate and its nodes' are issued
/// by.
fn bounded(limits: Limits) -> (StorageServer, Authority) {
    let authority = Authority::new();
    let listener = TcpListener::bind("127.0.0.1:0").expect("bound");
    let identity = authority.issue(&authority);
    let server = StorageServer::start(storage(), listener, &identity).expect("served");
    server.limit(limits);
    (server, authority)
}

/// Whether a node of `authority`'s, reaching `server` on a connection of
/// its own, is answered.
fn answered(server: &StorageServer, authority: &Authority) -> bool {
    node(server, authority)
        .read_journey(JourneyId::new(1))
        .is_ok()
}

#[test]
fn silent_and_slow_peers_past_the_connections_or_handshakes_are_closed_and_said() {
    let (server, _authority) = bounded(Limits {
        connections: 2,
        handshakes: 8,
        handshake_within: BOUND,
    });
    assert_eq!(server.refusing(), None);
    let at = server.address();
    let mut slow = Dribbling::to(at, SHORT);
    let mut quiet = silent(at, SHORT);
    let mut third = silent(at, BOUND);
    assert!(closed(&mut third), "the third connection is closed");
    assert!(!closed(&mut slow.tcp), "the slow one taken is held");
    assert!(!closed(&mut quiet), "the silent one taken is held");
    let said = server.refusing().expect("said");
    assert!(
        said.contains("2 connections") && said.contains("storage_connections"),
        "{said}"
    );
    drop((slow, quiet));

    let (server, _authority) = bounded(Limits {
        connections: 8,
        handshakes: 1,
        handshake_within: BOUND,
    });
    let mut slow = Dribbling::to(server.address(), SHORT);
    let mut second = silent(server.address(), BOUND);
    assert!(closed(&mut second), "the second handshake is refused");
    assert!(!closed(&mut slow.tcp), "the first is held");
    let said = server.refusing().expect("said");
    assert!(said.contains("storage_handshakes"), "{said}");
}

#[test]
fn a_handshake_dribbled_a_byte_at_a_time_is_cut_at_its_deadline_in_all() {
    let within = Duration::from_millis(400);
    let (server, _authority) = bounded(Limits {
        handshake_within: within,
        ..LISTENER
    });
    // Before the connect: the server's deadline runs from its accept.
    let began = Instant::now();
    let mut slow = Dribbling::to(server.address(), Duration::from_secs(10));
    assert!(closed(&mut slow.tcp), "cut");
    let cut = began.elapsed();
    assert!(
        cut >= within && cut < within * 4,
        "cut after {cut:?}, the deadline {within:?}"
    );
}

#[test]
fn a_node_is_served_while_silent_peers_fill_the_handshakes_and_are_cut() {
    let (server, authority) = bounded(Limits {
        connections: 8,
        handshakes: 2,
        handshake_within: SHORT,
    });
    let at = server.address();
    let filling = [silent(at, BOUND), silent(at, BOUND)];
    assert!(!answered(&server, &authority), "refused while they fill it");
    // Silent peers go on coming, one at a time, each held to its deadline.
    let done = Arc::new(AtomicBool::new(false));
    let coming = {
        let done = Arc::clone(&done);
        std::thread::spawn(move || {
            while !done.load(Ordering::SeqCst) {
                let mut peer = silent(at, BOUND);
                let _ = closed(&mut peer);
            }
        })
    };
    let until = Instant::now() + BOUND;
    let heard = loop {
        if answered(&server, &authority) || Instant::now() >= until {
            break Instant::now() < until;
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    done.store(true, Ordering::SeqCst);
    coming.join().expect("the silent peers");
    drop(filling);
    assert!(heard, "a node is answered once a silent peer is cut");
}

#[test]
fn a_failed_accept_is_asked_again_after_a_pause_never_at_once() {
    let authority = Authority::new();
    let identity = authority.issue(&authority);
    let config = tls::alpn::selecting(identity.server().expect("a server"), &[ALPN]);
    let accepting = Accepting {
        serving: Arc::new(Serving {
            storage: storage(),
            node: None,
            peers: Arc::default(),
            waiters: Arc::default(),
        }),
        config: Arc::new(config),
        counts: Arc::new(Counts::new(LISTENER)),
        stopping: Arc::new(AtomicBool::new(false)),
        served: Arc::default(),
    };
    let failed = AtomicU32::new(0);
    let began = Instant::now();
    // Out of handles four times in a row; the fifth finds it stopping.
    accept(
        || {
            if failed.fetch_add(1, Ordering::SeqCst) == 4 {
                accepting.stopping.store(true, Ordering::SeqCst);
            }
            Err(std::io::Error::other("out of handles"))
        },
        &accepting,
    );
    assert_eq!(failed.load(Ordering::SeqCst), 5);
    // 1, 2, 4 and 8 ms: a pause that doubles, where it asked again at once.
    assert!(began.elapsed() >= Duration::from_millis(15), "paused");
}

#[test]
fn a_stop_joins_every_connection_it_took_those_in_their_handshake_too() {
    let (server, authority) = bounded(Limits {
        handshake_within: Duration::from_secs(30),
        ..LISTENER
    });
    let at = server.address();
    let node = node(&server, &authority);
    node.read_journey(JourneyId::new(1)).expect("answered");
    let mut handshaking = [silent(at, SHORT), silent(at, SHORT), silent(at, SHORT)];
    for tcp in &mut handshaking {
        assert!(!closed(tcp), "taken, and held in its handshake");
        tcp.set_read_timeout(Some(BOUND)).expect("bounded");
    }
    let (stopped, stop) = mpsc::channel();
    let stopping = std::thread::spawn(move || {
        server.stop();
        let _ = stopped.send(());
    });
    let ended = stop.recv_timeout(BOUND);
    stopping.join().expect("the stop");
    assert!(ended.is_ok(), "the stop waited out a handshake's deadline");
    for tcp in &mut handshaking {
        assert!(closed(tcp), "each connection it took ended with its thread");
    }
    drop(node);
}
