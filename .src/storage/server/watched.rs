//! A Storage node's connection read until the server stops, once its
//! handshake has finished (`super::serve`).

use std::io::{ErrorKind, Read};
use std::sync::atomic::{AtomicBool, Ordering};

/// A connection read until the server stops: looked at before every read,
/// so one whose node asks again as soon as it is answered ends at its next
/// question, its last answered; and a read that waited `WATCH` with
/// nothing come is tried again, where the server is not stopping. Nothing
/// read is lost by it: what TLS has taken off the socket it keeps until it
/// is read.
pub(super) struct Watched<'a> {
    pub(super) guarded: tls::GuardedServer,
    pub(super) stopping: &'a AtomicBool,
}

impl Read for Watched<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        loop {
            if self.stopping.load(Ordering::SeqCst) {
                return Err(ErrorKind::ConnectionAborted.into());
            }
            match self.guarded.read(buffer) {
                Err(error)
                    if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
                read => return read,
            }
        }
    }
}
