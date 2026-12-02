//! Who is looked for among the Storage nodes listed as it asks to follow
//! (open problem 160; ADR-0056, amendment 2026-12-02; the owner,
//! 2026-12-02: *Yes, go ahead*), on a primary served alone, promoted by
//! hand and settling nothing, so every round of asking the ones listed again
//! is one a refusal started: a certificate of another authority, refused by
//! its handshake, and a person's, of no node's standing, start none; a node
//! none of them presents starts at most one a silence, however often it
//! asks; and a Storage node listed still follows.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread::JoinHandle;

use super::*;
use crate::storage::server::ALPN;
use crate::storage::standby::Follow;
use crate::storage::wire::{self, Answer, Request};

/// How long a stop gives each knock on its listener to be heard.
const WAKE: Duration = Duration::from_secs(1);

/// A Storage node listed that answers nobody: each connection it is asked
/// on is counted and closed at once, so each round of asking every one
/// listed again reaches it once, and fails there at once.
struct Unanswering {
    address: SocketAddr,
    asked: Arc<AtomicUsize>,
    stopping: Arc<AtomicBool>,
    accepting: Option<JoinHandle<()>>,
}

impl Unanswering {
    fn new() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bound");
        let address = listener.local_addr().expect("an address");
        let asked = Arc::new(AtomicUsize::new(0));
        let stopping = Arc::new(AtomicBool::new(false));
        let accepting = {
            let (asked, stopping) = (Arc::clone(&asked), Arc::clone(&stopping));
            std::thread::spawn(move || {
                // bounded: it listens as long as the test runs; its drop wakes it
                for connection in listener.incoming() {
                    if stopping.load(Ordering::SeqCst) {
                        return;
                    }
                    if connection.is_ok() {
                        asked.fetch_add(1, Ordering::SeqCst);
                    }
                }
            })
        };
        Self {
            address,
            asked,
            stopping,
            accepting: Some(accepting),
        }
    }

    /// How many rounds reached it.
    fn rounds(&self) -> usize {
        self.asked.load(Ordering::SeqCst)
    }
}

impl Drop for Unanswering {
    fn drop(&mut self) {
        self.stopping.store(true, Ordering::SeqCst);
        if let Some(accepting) = self.accepting.take() {
            let address = self.address;
            let _ = net::accepting::woken(accepting, WAKE, || net::accepting::knock(address, WAKE));
        }
    }
}

/// A connection to the Storage node at `address`, presenting `identity`,
/// on which it asked to follow. Its handshake is made as it asks: one the
/// node refused is found by what it answers.
pub(super) fn asking_to_follow(address: &str, identity: &tls::Identity) -> tls::Guarded {
    let tcp = net::connect(address, Some(Duration::from_secs(2))).expect("connected");
    tcp.set_read_timeout(Some(Duration::from_secs(2)))
        .expect("bounded");
    let config = Arc::new(tls::alpn::offering(
        identity.client().expect("a client"),
        &[ALPN],
    ));
    let mut connection = tls::client_with("127.0.0.1", tcp, config).expect("a session");
    let asked = Follow {
        epoch: 0,
        history: 0,
        next: [1; 3],
    };
    let _ = wire::send(&mut connection, &Request::Follow(asked));
    connection
}

/// What the Storage node answered on `connection`, where it answered.
fn answer(connection: &mut tls::Guarded) -> Option<Answer> {
    wire::receive::<Answer>(connection).ok().flatten()
}

/// Its refusal in words, where it answered one.
pub(super) fn refusal(connection: &mut tls::Guarded) -> Option<String> {
    match answer(connection) {
        Some(Answer::Failed(refused)) => Some(refused),
        _ => None,
    }
}

/// Bounded as [`timings`], its silence longer than this test runs: every
/// refusal after a round falls within that round's silence. Nothing here
/// waits it out: each Storage node asked answers, or closes, at once.
fn quiet() -> Timings {
    Timings {
        silence: Duration::from_secs(10),
        ..timings()
    }
}

#[test]
fn only_a_node_is_looked_for_among_those_listed_and_asking_them_again_is_bounded() {
    let authority = Authority::new();
    let unanswering = Unanswering::new();
    let (mut bound, mut listed) = listeners(2);
    listed.push(unanswering.address.to_string());
    let standby_listener = bound.pop().expect("two");
    let primary_listener = bound.pop().expect("one");
    let (first, second) = (Own::new(), Own::new());
    let standby_identity = authority.issue(&authority);
    let (primary, primary_server) = presenting(
        &first,
        (primary_listener, &listed),
        &authority.issue(&authority),
        quiet(),
    );
    let (standby, standby_server) = presenting(
        &second,
        (standby_listener, &listed),
        &standby_identity,
        quiet(),
    );
    // Settling nothing: no round is asked but those its refusals start.
    primary.promote(1).expect("promoted");

    // A certificate of another authority, refused by the handshake, and a
    // person's, the cluster's but no node's: neither is looked for.
    let elsewhere = Authority::new().issue(&authority);
    let answered = answer(&mut asking_to_follow(&listed[0], &elsewhere));
    assert!(answered.is_none(), "{answered:?}");
    let person = authority.issue_person(&authority);
    let refused = refusal(&mut asking_to_follow(&listed[0], &person)).expect("refused in words");
    assert!(refused.starts_with("REFUSED"), "{refused}");
    assert!(refused.contains("it is no node"), "{refused}");
    assert_eq!(unanswering.rounds(), 0, "a round asked for no node");

    // A node of another role, of the cluster's authority, asking again and
    // again: each refused in words, the first asking every one listed again
    // once, every other within that round's silence asking none.
    let other = authority.issue(&authority);
    for _ in 0..20 {
        let refused = refusal(&mut asking_to_follow(&listed[0], &other)).expect("refused");
        assert!(
            refused.contains("none of the Storage nodes listed"),
            "{refused}"
        );
    }
    assert_eq!(unanswering.rounds(), 1, "rounds for a node not listed");

    // The Storage node listed, found by that round: it follows, asking none.
    let connection = asking_to_follow(&listed[0], &standby_identity);
    let follows = || {
        primary
            .followers()
            .iter()
            .any(|follower| follower.place == Some(1))
    };
    assert!(
        until(Duration::from_secs(5), follows),
        "not followed: {}",
        primary.said()
    );
    assert_eq!(unanswering.rounds(), 1, "a round for a node listed");
    drop(connection);
    assert!(
        until(Duration::from_secs(5), || primary.followers().is_empty()),
        "{}",
        primary.said()
    );
    for (node, server) in [(primary, primary_server), (standby, standby_server)] {
        node.stop();
        server.stop();
    }
}
