//! Which of the Storage nodes listed a caller is, by the certificate it
//! proved (open problem 135; ADR-0056, amendment 2026-11-24): what alone
//! admits a node to follow a primary, be handed its writes and its data
//! keys, and be named its successor.
//!
//! A Storage node presents one certificate, its node's, as a server to
//! whoever reaches it at the address listed and as a client to whoever it
//! reaches (`[storage] certificate`). Each Storage node keeps the leaf every
//! one listed presented as it asked it its standing, that one's host
//! checked against the address listed by the TLS client
//! (`super::finding`). A caller presenting one of those leaves proved, in
//! its handshake, that it holds that Storage node's key: it is that one, at
//! that place. A node of another role — a certificate of the same
//! authority, for the same host even — presents none of them, and is
//! refused. The place is never what the caller says: until 2026-11-24
//! `Follow` carried it, and any node's certificate could follow, be handed
//! whole copies with their data keys, and name itself the successor.
//!
//! **Asked again, bounded** ([`AskedAgain`]; open problem 160; ADR-0056,
//! amendment 2026-12-02). A node whose leaf no Storage node presented when
//! last asked has each asked again, as one renews its certificate: one
//! round at a time, and none within a `[tuning] storage_silence` of the
//! last, since a primary asks each that often anyway and keeps what it
//! presents (`super::finding`), so a round sooner would learn at most a
//! silence earlier what that asking learns. Only a node is asked about at
//! all: a person's certificate never starts a round (`server::admitted`).
//! Until 2026-12-02 every refused `follow`, a person's included, had every
//! one listed asked again, a handshake with each.

use std::sync::Mutex;
use std::time::Duration;
use xcore::Clock;
use xcore::clock::between;
use xcore::lock::Locked;

use super::StorageNode;

impl StorageNode {
    /// The leaf certificate the Storage node listed at `place` presented on
    /// `connection`, kept as what that one proves itself by.
    pub(super) fn presented_on(&self, place: usize, connection: &tls::Guarded) {
        let Some(leaf) = connection.conn.peer_certificates().and_then(<[_]>::first) else {
            return;
        };
        if let Some(kept) = self.presented.locked().get_mut(place) {
            *kept = Some(leaf.as_ref().to_vec());
        }
    }

    /// The place among the Storage nodes listed of the one that presents
    /// `leaf`, a node's, never this node's own: where none presented it
    /// when last asked, each is asked again, where no round is under way
    /// and none ended within the silence, counted on its Clock
    /// ([`AskedAgain`]). None where it is no Storage node listed, two
    /// present it, or none was asked again.
    #[must_use]
    pub fn listed_as(&self, leaf: &[u8]) -> Option<usize> {
        self.presenting(leaf).or_else(|| {
            let within = (self.clock.as_ref(), self.timings.silence);
            let asked = self.asked_again.round(within, || {
                let _ = self.standings();
            });
            if asked { self.presenting(leaf) } else { None }
        })
    }

    /// [`StorageNode::listed_as`], by what was kept alone.
    fn presenting(&self, leaf: &[u8]) -> Option<usize> {
        let own = self.place();
        let presented = self.presented.locked();
        let mut places = presented
            .iter()
            .enumerate()
            .filter(|(place, kept)| Some(*place) != own && kept.as_deref() == Some(leaf))
            .map(|(place, _)| place);
        let first = places.next();
        if places.next().is_some() {
            return None;
        }
        first
    }
}

/// Where a Storage node's asking every one listed again, for a leaf none
/// presented, stands: one round at a time, and none within an interval of
/// the last one's end, counted on the monotonic reading of the Clock it was
/// handed (ADR-0068, amendment 2026-11-15).
#[derive(Default)]
pub(super) struct AskedAgain(Mutex<Round>);

/// The last round of asking again: none yet, one under way, or the
/// monotonic reading it ended at.
#[derive(Default)]
enum Round {
    #[default]
    Never,
    UnderWay,
    Ended(i128),
}

impl AskedAgain {
    /// `ask` run where no round is under way and none ended within
    /// `interval` on `clock`: whether it ran. The round ends as `ask`
    /// returns, or unwinds, so one that panicked holds back none after it.
    fn round(&self, (clock, interval): (&dyn Clock, Duration), ask: impl FnOnce()) -> bool {
        {
            let mut last = self.0.locked();
            let due = match *last {
                Round::Never => true,
                Round::UnderWay => false,
                Round::Ended(ended) => between(ended, clock.monotonic_nanos()) >= interval,
            };
            if !due {
                return false;
            }
            *last = Round::UnderWay;
        }
        let _ending = Ending(self, clock);
        ask();
        true
    }
}

/// A round under way, ended as it is dropped, at its clock's reading then.
struct Ending<'a>(&'a AskedAgain, &'a dyn Clock);

impl Drop for Ending<'_> {
    fn drop(&mut self) {
        *self.0.0.locked() = Round::Ended(self.1.monotonic_nanos());
    }
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::mpsc;
    use std::time::Duration;
    use xcore::Clock;
    use xcore::clock::Stepped;

    use super::AskedAgain;

    /// The least span between two rounds: any, since the clock is stepped.
    const INTERVAL: Duration = Duration::from_secs(1);

    #[test]
    fn one_round_at_a_time_and_none_within_the_interval_of_the_last() {
        let clock = Stepped::default();
        let within: (&dyn Clock, Duration) = (&clock, INTERVAL);
        let asked = AskedAgain::default();
        assert!(asked.round(within, || {}), "the first is asked");
        clock.pass(INTERVAL.saturating_sub(Duration::from_nanos(1)));
        assert!(
            !asked.round(within, || panic!("asked within the interval")),
            "none within the interval of the last"
        );
        clock.pass(Duration::from_nanos(1));
        assert!(asked.round(within, || {}), "one once it passed");

        // One under way: none other meanwhile, its interval passed or not.
        clock.pass(INTERVAL);
        let (entered, under_way) = mpsc::channel();
        let (release, released) = mpsc::channel::<()>();
        let shared = &asked;
        std::thread::scope(|scope| {
            let asking = scope.spawn(move || {
                shared.round(within, move || {
                    entered.send(()).expect("told");
                    released.recv().expect("released");
                })
            });
            under_way.recv().expect("under way");
            clock.pass(INTERVAL);
            assert!(
                !asked.round(within, || panic!("two rounds at once")),
                "none while one is under way"
            );
            release.send(()).expect("released");
            assert!(asking.join().expect("asked"), "the one under way ran");
        });
        clock.pass(INTERVAL);
        assert!(asked.round(within, || {}), "one once it ended");
    }

    #[test]
    fn a_round_that_panicked_holds_back_none_after_it() {
        let clock = Stepped::default();
        let within: (&dyn Clock, Duration) = (&clock, INTERVAL);
        let asked = AskedAgain::default();
        let panicking = AssertUnwindSafe(|| asked.round(within, || panic!("failed")));
        assert!(catch_unwind(panicking).is_err(), "it panicked");
        clock.pass(INTERVAL);
        assert!(asked.round(within, || {}), "ended as it unwound");
    }
}
