//! Xmip Storage: the doorway to all storage.
//!
//! The nodes of the Storage role serve every storage operation, and every
//! other node calls them, never a database (`runtime-model.md` section 3;
//! ADR-0056, amendment 2026-10-01). [`XmipStorage`] is those operations:
//!
//! - **the runtime database**, the Ledger: write and read a Stream chunk, a
//!   Message and a Journey; write a Publication — a Message, its Journeys,
//!   those held and queued, its node's claims, its Dead Message Queue entry,
//!   its audit record — as one; read a queue oldest first, or what is due in
//!   it, or a sequence's head with when the write that moved it is durable;
//!   wait on queues until a write puts a Message in one, answered with
//!   what is due there, and on a sequence's head, an Instance or a key until
//!   a write moves it (`watch`);
//!   read and replay a node's Dead Message Queue; claim, renew and release
//!   a Message — the claim a send is taken under answered ahead of its
//!   sync, with when it is durable; hand a step on; write an audit record;
//! - **a search** of any of them: the records one index of one table finds,
//!   in the clear (`query`, proposed 2026-10-09);
//! - **the audit keeper**, moving audit records, each with its Streams'
//!   bytes, to the audit database (ADR-0062, ADR-0070);
//! - **the administration database**: what must be shared and kept over
//!   time, never configuration (`deployment-model.md` section 7);
//! - **the audit database**: the audit kept over time, on storage of its own.
//!
//! **Every write counts only once the database has it durably** (the owner,
//! 2026-10-01: *Safe way*): synced on an embedded Storage node, committed
//! behind a database server. A Stream chunk counts with its Publication
//! ([`XmipStorage::write_chunk`]), and a Publication once its [`Durable`]
//! says, so a receive cycle is one statement ([`statement`]).
//!
//! **An operation is all or nothing.** Where one fails half-way, nothing of
//! it is written, though the others sharing its write are.
//!
//! Three things answer to the trait: [`Embedded`], in process on a node of
//! the Storage role; [`StorageClient`], every other node's, round robin over
//! Xmip's TLS; and whatever serves a database server, which follows. Nothing
//! above them knows which it has.

mod act;
mod audit_entry;
mod audited;
#[cfg(test)]
mod authority;
mod chain;
mod claim;
mod claimed;
pub mod client;
mod columns;
mod commit;
pub mod database;
mod dead;
mod due;
mod durable;
mod embedded;
mod facts;
mod failed;
mod hand_on;
mod hold;
mod instance;
mod kept_audit;
mod membership;
mod monotonic_clock;
mod origin;
mod publication;
mod query;
mod queue;
mod record;
mod row;
pub mod schema;
mod secret;
mod server;
pub mod standby;
mod stream;
mod watch;
mod wire;

pub use act::{ActOutcome, ActRecord};
pub use audit_entry::{AuditBody, AuditEntry};
pub use audited::{Audited, KeptStream};
pub use chain::{canonical_form, carried_streams, chain_digest};
pub use claimed::Claimed;
pub use client::{Reached, StorageClient, statement};
pub use dead::{
    Dead, DeadEntry, DeadMessage, DeadQueue, Named, Replay, Replayed, dead_message_queue,
};
pub use due::{DuePart, DueQueue};
pub use durable::Durable;
pub use embedded::{Embedded, WRITER_KEPT};
pub use facts::{AuditFacts, JourneyFacts, MessageFacts};
pub use failed::{Failed, FailedQueue, Failure};
pub use hand_on::{HandOn, Wait};
pub use hold::{Head, Held, HeldQueue, Hold, named};
pub use instance::{InstanceKey, InstanceRecord, InstanceWrite, Turn};
pub use kept_audit::KeptAudit;
pub use membership::MemberRecord;
pub use publication::Publication;
pub use query::{Ask, Query, Span};
#[cfg(any(test, feature = "test-support"))]
pub use queue::gap::across_a_gap;
pub use record::{
    AdministrationKind, AdministrationRecord, Claim, JourneyRecord, MessageRecord, StreamChunk,
};
pub use secret::{SecretEntry, SecretRecord, StoredSecrets};
pub use server::{ALPN, HOLD, LISTENER, Peer, StorageServer};
pub use standby::{Standing, StorageNode};
pub use stream::{ChunkReader, Chunked, DIGEST, StreamDigest, StreamRecord};
pub use watch::{Moved, Position, UNWAITED, Waiter, Watched};

use std::sync::Arc;
use std::time::Duration;

use xcore::{AuditId, JourneyId, MessageId, SecretName, StreamId};

use crate::PersistError;

/// Xmip Storage's operations, over whichever databases are behind them.
///
/// Every operation answers in the Storage node's own time and on its own
/// clock; a claim's lapse is the Storage node's to decide, so no two
/// claimants' clocks are ever compared. Every error is a [`PersistError`],
/// so a record that fails its authentication tag reaches the caller as
/// [`PersistError::Refused`], to be audited (ADR-0062, ADR-0063).
pub trait XmipStorage: Send + Sync {
    /// Write a Stream chunk, replacing one of the same Stream and number:
    /// in order with every other write, and **durable with the next
    /// durable write, not on return** — on the embedded Storage node its
    /// Publication's sync covers it (`persist::Engine::apply_deferred`).
    /// Nothing is acknowledged before the Publication referring to it
    /// commits, so a receive cycle costs one sync, and a crash before
    /// Publication leaves at most chunks no Message refers to, which the
    /// sender, never acknowledged, sends again.
    ///
    /// # Errors
    ///
    /// When it cannot be written.
    fn write_chunk(&self, chunk: &StreamChunk) -> Result<(), PersistError>;

    /// A Stream's chunk by its number, or `None`.
    ///
    /// # Errors
    ///
    /// When it cannot be read, or fails its tag.
    fn read_chunk(&self, stream: StreamId, index: u32)
    -> Result<Option<StreamChunk>, PersistError>;

    /// Write a Stream's last chunk and the Stream's own record as one write
    /// — durable with the next durable write, as every chunk is
    /// ([`XmipStorage::write_chunk`]) — once, as its writer ends it: a
    /// Stream is written once and never changed, and every Message that
    /// refers to it, the one received and any assigned from it, refers to
    /// this one record (the owner, 2026-10-09: *A new message might refer
    /// to the same stream*). Its time is the Storage node's.
    ///
    /// # Errors
    ///
    /// When it cannot be written.
    fn write_stream(&self, last: &StreamChunk, stream: &StreamRecord) -> Result<(), PersistError>;

    /// A Stream's own record — its length and its chunks — or `None`.
    ///
    /// # Errors
    ///
    /// When it cannot be read, or fails its tag.
    fn read_stream(&self, stream: StreamId) -> Result<Option<StreamRecord>, PersistError>;

    /// Write a Message, replacing the last written under its identifier.
    ///
    /// # Errors
    ///
    /// When it cannot be written.
    fn write_message(&self, message: &MessageRecord) -> Result<(), PersistError>;

    /// A Message as last written, or `None`.
    ///
    /// # Errors
    ///
    /// When it cannot be read, or fails its tag.
    fn read_message(&self, message: MessageId) -> Result<Option<MessageRecord>, PersistError>;

    /// Write a Journey, replacing the last written under its identifier.
    ///
    /// # Errors
    ///
    /// When it cannot be written.
    fn write_journey(&self, journey: &JourneyRecord) -> Result<(), PersistError>;

    /// A Journey as last written, or `None`.
    ///
    /// # Errors
    ///
    /// When it cannot be read, or fails its tag.
    fn read_journey(&self, journey: JourneyId) -> Result<Option<JourneyRecord>, PersistError>;

    /// Write a Publication as one atomic write: its Message, its Journeys,
    /// the ones held, the claims its node takes on them and its audit
    /// record, together, or nothing — once, by its Message. The claims its
    /// node holds of those it asked for, **answered once decided and
    /// readable, before its sync**, and when it is durable ([`Durable`]):
    /// nothing is acknowledged, and no far end sees a Message of it, before
    /// that. Asked again after a lost answer, it writes nothing and answers
    /// the claims of it its node still holds under their tokens.
    /// # Errors
    /// When it cannot be written, or its Message was published before as
    /// another Publication; nothing of it is written then.
    fn publish(&self, publication: Publication) -> Result<(Vec<Claim>, Durable), PersistError>;

    /// What `queue` holds: its places, how many, and up to `most` of them
    /// from the place `from` on, oldest first, one range of its index by
    /// place. `most` zero reads no entry: its places and its first.
    ///
    /// # Errors
    ///
    /// When it cannot be read, or fails its tag: the caller tries again,
    /// and takes nothing past what it could not read.
    fn read_held(&self, queue: u128, from: u64, most: u32) -> Result<HeldQueue, PersistError>;

    /// The sequence `queue`'s first `most` places, as
    /// [`XmipStorage::read_held`] reads them from its first, and when the
    /// write that last moved its head is durable, where it is not yet: a
    /// place let go of is readable before its sync, and the next of a
    /// sequence lets its far end see nothing before the write that let it
    /// head is durable, wherever that write was asked, so the order survives
    /// any crash (the owner, 2026-11-15: *Wait for the disk*; ADR-0018,
    /// amendment 2026-11-15). `None` where no write under way moved it, as
    /// is common: nothing more is read or waited for. Where nothing answers
    /// it sooner, it is answered once that write is durable, `None` then.
    ///
    /// # Errors
    ///
    /// As [`XmipStorage::read_held`].
    fn read_head(&self, queue: u128, most: u32) -> Result<Head, PersistError>;

    /// `queue`'s index of failed Messages ([`Failed`]), read as `read_held` reads a queue.
    ///
    /// # Errors
    /// When it cannot be read, or fails its tag.
    fn read_failed(&self, queue: u128, from: u64, most: u32) -> Result<FailedQueue, PersistError>;

    /// `part` of `queue` by when each is due ([`DueQueue`]): up to `most`
    /// from the due time and place `from` on, a range from where its first is.
    /// # Errors
    /// When it cannot be read, or fails its tag.
    fn read_due(
        &self,
        queue: u128,
        part: DuePart,
        from: (u64, u64),
        most: u32,
    ) -> Result<DueQueue, PersistError>;

    /// Wait, for at most `bound` of `asked` — `(bound, due)` — on what
    /// `seen` names — a queue's tail or
    /// head, an Instance, a key ([`Watched`]) — each with where its waiter
    /// last saw it stand ([`Position`]): every one that stands elsewhere
    /// now, as it stands — at once where one does as the wait begins, else
    /// as soon as a write moves one, on whichever node — or none where
    /// nothing moved within `bound`, or within the longest a Storage node
    /// holds a wait ([`HOLD`]), or `waiter` was stopped or renewed
    /// (`watch`). Each queue's tail that moved comes with the first `due` of
    /// what is due in it, read as the wait is answered ([`Moved`]), so its
    /// waiter claims without a read of its own. Every waiter on one is woken
    /// by a write that moves it.
    ///
    /// # Errors
    ///
    /// Where a count cannot be read, or no Storage node answered — each
    /// that is stopping or the primary no more refuses it
    /// ([`PersistError::Standby`]), and the next is asked at once: the
    /// waiter rests its bound and asks again ([`Waiter::rest`]).
    fn wait_queues(
        &self,
        seen: &[Position],
        asked: (Duration, u32),
        waiter: &Arc<Waiter>,
    ) -> Result<Vec<Moved>, PersistError>;

    /// A node's Dead Message Queue, `queue` ([`dead_message_queue`]): its
    /// places, how many it holds, and up to `most` entries from the place
    /// `from` on, oldest first, as [`XmipStorage::read_held`] reads a queue.
    ///
    /// # Errors
    ///
    /// When it cannot be read, or fails its tag.
    fn read_dead(&self, queue: u128, from: u64, most: u32) -> Result<DeadQueue, PersistError>;

    /// What `queue` keeps for `message`: its entry, that it was replayed,
    /// or that it never kept one.
    ///
    /// # Errors
    ///
    /// When it cannot be read, or fails its tag.
    fn read_dead_message(&self, queue: u128, message: MessageId)
    -> Result<DeadEntry, PersistError>;

    /// Replay an entry as one atomic write: the Journeys its Message opened
    /// against the Subscriptions of now, the ones held, and its audit
    /// record written, and the entry taken out — or nothing. Asked again
    /// after a lost answer, or once another replayed it, it writes nothing
    /// and says [`Replayed::Before`].
    ///
    /// # Errors
    ///
    /// When it cannot be read or written; nothing of it is written then.
    fn replay(&self, replay: &Replay) -> Result<Replayed, PersistError>;

    /// What a Message is acted on under the claim taken on `journey`, as one
    /// request ([`Claimed`]): its place `at` in `queue` — one entry at most,
    /// as [`XmipStorage::read_held`] reads it — the Journey, the Message it
    /// holds last and the record of the Stream that Message's first Section
    /// is over, each found by what Xmip Storage keeps of it in columns. One
    /// round trip over the wire, where the reads one by one were four (open
    /// problem 46, 2026-11-12); the four reads where nothing answers it
    /// whole.
    ///
    /// # Errors
    ///
    /// When one cannot be read, or fails its tag.
    fn read_claimed(
        &self,
        queue: u128,
        at: u64,
        journey: JourneyId,
    ) -> Result<Claimed, PersistError> {
        claimed::read(self, (queue, at), journey)
    }

    /// Claim the Message of `journey` for `holder` under `token` for `lease`: a
    /// conditional update — set the holder where there is none or the last
    /// one's claim has lapsed — time-limited (`runtime-model.md` section 3).
    /// The claim taken, or `None` where another holds it. A claimant that
    /// asks again under the token it holds by gets its claim back, so a
    /// request repeated after a lost answer takes nothing twice.
    ///
    /// # Errors
    ///
    /// When it cannot be read or written.
    fn claim(
        &self,
        journey: JourneyId,
        holder: &str,
        token: u128,
        lease: Duration,
    ) -> Result<Option<Claim>, PersistError>;

    /// [`XmipStorage::claim`] answered once decided and readable, before
    /// its sync, with when it is durable ([`Durable`]): a send under it lets
    /// its far end see nothing before that, and abandons what it prepared
    /// where it never is — a claim lost before it is durable is a send no
    /// far end saw (ADR-0018, amendment 2026-11-12). Asked again under its
    /// token, it is that claim, durable with the batch that took it. Where
    /// nothing answers it sooner, the claim answered once durable.
    ///
    /// # Errors
    ///
    /// As [`XmipStorage::claim`].
    fn claim_ahead(
        &self,
        journey: JourneyId,
        holder: &str,
        token: u128,
        lease: Duration,
    ) -> Result<(Option<Claim>, Durable), PersistError> {
        let claim = self.claim(journey, holder, token, lease)?;
        Ok((claim, Durable::kept()))
    }

    /// Renew every one of `claims` for `lease` from now, while the work
    /// runs, in one request: those still their holder's, renewed — a claim
    /// held to a later deadline, a retry's due time and a lease past it,
    /// keeps that deadline, never shortened — and none of those no longer
    /// their holder's, released, or lapsed and taken by another. A node
    /// renews all its claims at once, so one slow answer costs one wait,
    /// never one per claim.
    ///
    /// # Errors
    ///
    /// When it cannot be read or written.
    fn renew(&self, claims: &[Claim], lease: Duration) -> Result<Vec<Claim>, PersistError>;

    /// Give `claim` back, as a draining stop does rather than letting it
    /// lapse (ADR-0018 clause 12): `true` where it was its holder's to give.
    /// A claim given back is not a step handed on: a hand-on under it after
    /// is `false`.
    ///
    /// # Errors
    ///
    /// When it cannot be read or written.
    fn release(&self, claim: &Claim) -> Result<bool, PersistError>;

    /// Hand a step on as one atomic write: its result, the Messages it made,
    /// the Messages that go on, the queues it leaves and the places it
    /// takes, and the claim released — or kept until a due time, where the
    /// step waits — together; or nothing, and `false`, where the claim is no
    /// longer its holder's. A hand-on repeated after a lost answer is `true`
    /// and writes nothing again; one after its claim was only given back is
    /// `false`. Answered once durable, with what its batch worked for it
    /// ([`Durable::worked`]): a Message's share of the Storage node's work
    /// on its hand-on, which its own share counts (2026-11-15); nothing
    /// where the Storage node is reached over the wire, which tells none.
    ///
    /// # Errors
    ///
    /// When it cannot be read or written; nothing of it is written then.
    fn hand_on(&self, hand_on: HandOn) -> Result<(bool, Durable), PersistError>;

    /// Hand a Work Process's turn on as one atomic write: its Message's
    /// hand-on, the Instances it moved and the correlation keys it set and
    /// let go; or nothing, and `false`, where the claim is no longer its
    /// holder's or an Instance no longer stands at the turn it was read at
    /// (`instance`).
    ///
    /// # Errors
    ///
    /// When it cannot be read or written; nothing of it is written then.
    fn turn(&self, turn: &Turn) -> Result<bool, PersistError>;

    /// The Work Process Instance `instance`, where the Ledger keeps one.
    ///
    /// # Errors
    ///
    /// When it cannot be read.
    fn read_instance(&self, instance: u128) -> Result<Option<InstanceRecord>, PersistError>;

    /// The Instance the correlation key `correlation` belongs to, where one
    /// does.
    ///
    /// # Errors
    ///
    /// When it cannot be read.
    fn read_instance_key(&self, correlation: u128) -> Result<Option<u128>, PersistError>;
    /// Write an audit record to the runtime database, where it is first
    /// written (ADR-0062, amendment 2026-10-01).
    ///
    /// # Errors
    ///
    /// When it cannot be written; the caller writes it to the operating
    /// system's log then (ADR-0062 clause 3).
    fn write_audit(&self, entry: &AuditEntry) -> Result<(), PersistError>;

    /// The audit keeper: move up to `most` audit records, oldest first, to
    /// the administration database, each once by its identifier, its body
    /// in chunks of `chunk` bytes — the size the runtime writes a Stream in
    /// — and each Stream it carries in chunks beside it with the Stream's
    /// record (ADR-0070; `audited`, `kept_audit`), chained in its writer's
    /// audit chain (`chain`). How many moved.
    ///
    /// # Errors
    ///
    /// When either database cannot be read or written.
    fn keep_audit(&self, most: u32, chunk: usize) -> Result<u32, PersistError>;

    /// An audit record the keeper moved, its body in chunks beside it.
    ///
    /// # Errors
    ///
    /// When it cannot be read, or fails its tag.
    fn read_kept_audit(&self, id: AuditId) -> Result<Option<KeptAudit>, PersistError>;

    /// The Stream `stream` a kept audit record carries, as the keeper kept
    /// it — its length, its chunks, its digest — or `None` where it carries
    /// no such Stream (ADR-0070; the `audit_stream` table).
    ///
    /// # Errors
    ///
    /// When it cannot be read, or fails its tag.
    fn read_kept_audit_stream(
        &self,
        id: AuditId,
        stream: StreamId,
    ) -> Result<Option<StreamRecord>, PersistError>;

    /// A chunk of what the keeper kept beside a record in chunks — its body
    /// where `stream` is `None`, else the Stream it carries — by its number,
    /// or `None` past its last (ADR-0070). Read them through
    /// [`ChunkReader::audit_body`] and [`ChunkReader::audited`], which hold
    /// them to the length and digest the record keeps.
    ///
    /// # Errors
    ///
    /// When it cannot be read, or fails its tag.
    fn read_kept_audit_chunk(
        &self,
        id: AuditId,
        stream: Option<StreamId>,
        index: u32,
    ) -> Result<Option<Vec<u8>>, PersistError>;

    /// Write an administration record, replacing the last of its kind and
    /// identifier.
    ///
    /// # Errors
    ///
    /// When it cannot be written.
    fn write_administration(&self, record: &AdministrationRecord) -> Result<(), PersistError>;

    /// An administration record, or `None`.
    ///
    /// # Errors
    ///
    /// When it cannot be read, or fails its tag.
    fn read_administration(
        &self,
        kind: AdministrationKind,
        id: u128,
    ) -> Result<Option<AdministrationRecord>, PersistError>;

    /// An administration record gone. Removing what is absent is not an
    /// error.
    ///
    /// # Errors
    ///
    /// When it cannot be written.
    fn remove_administration(&self, kind: AdministrationKind, id: u128)
    -> Result<(), PersistError>;

    /// Set a secret, replacing the one of its name, which keeps the
    /// identifier it had; its time is Xmip Storage's to set (`secret`).
    ///
    /// # Errors
    ///
    /// When it cannot be written.
    fn write_secret(&self, secret: &SecretRecord) -> Result<(), PersistError>;

    /// The secret `name` with its value, or `None`: for the node that
    /// presents it, never for a surface.
    ///
    /// # Errors
    ///
    /// When it cannot be read, or fails its tag.
    fn read_secret(&self, name: &SecretName) -> Result<Option<SecretRecord>, PersistError>;

    /// Every secret kept, by name, without its value.
    ///
    /// # Errors
    ///
    /// When it cannot be read, or fails its tag.
    fn list_secrets(&self) -> Result<Vec<SecretEntry>, PersistError>;

    /// Write a node's row of the `membership` table, keyed by its process.
    /// A process with no row registers: its row written as its node's
    /// latest, the row of its node before it no longer the latest, in one
    /// write. A process with a row updates that row alone, whether it is
    /// its node's latest kept and no other row touched, so an earlier
    /// start's stop never takes its successor's place. When it started, and
    /// where the row says it stopped when it did, are Xmip Storage's to set
    /// (`membership`). Every waiter on the table is told
    /// ([`Watched::Membership`]).
    ///
    /// # Errors
    ///
    /// When it cannot be read or written; and, nothing written, where the
    /// process's row names another node.
    fn write_member(&self, member: &MemberRecord) -> Result<(), PersistError>;

    /// The members now: each node's latest row, by its node, running or
    /// stopped in order.
    ///
    /// # Errors
    ///
    /// When it cannot be read, or fails its tag.
    fn read_members(&self) -> Result<Vec<MemberRecord>, PersistError>;

    /// Ask an operator's act of the node `act` names: written asked to the
    /// `operator_act` table with who asked, how the door proved them, the
    /// role it judged them by, the relay and the door, at the next place
    /// among the acts asked of that node and when, both Xmip Storage's to
    /// set; and every node waiting on the acts asked of it told at once
    /// ([`Watched::Acts`]). The act as written. Asked again by its
    /// identifier after a lost answer, it writes nothing and answers the
    /// act as kept (`act`).
    ///
    /// # Errors
    ///
    /// When it cannot be written.
    fn ask_act(&self, act: &ActRecord) -> Result<ActRecord, PersistError>;

    /// Decide the act `act` — taken, refused or failed, with its node's
    /// sentence — as a conditional write that takes effect only where it is
    /// still asked, so an act is decided once; every waiter on it told
    /// ([`Watched::Act`]). The act as it stands: decided by this write, or
    /// as it was decided before.
    ///
    /// # Errors
    ///
    /// When it was never asked, the decision is asked, or it cannot be read
    /// or written.
    fn decide_act(&self, act: u128, decided: (ActOutcome, &str))
    -> Result<ActRecord, PersistError>;

    /// Up to `most` of the acts asked of the node at `node` after the place
    /// `after`, oldest first: every one, or, where `open` says, only those
    /// still asked, found in an index that holds those alone.
    ///
    /// # Errors
    ///
    /// When they cannot be read, or one fails its tag.
    fn read_acts(
        &self,
        node: &str,
        page: (u64, u32),
        open: bool,
    ) -> Result<Vec<ActRecord>, PersistError>;

    /// The identifiers of the records `query` finds, up to its most, in
    /// its index's order or the reverse: one index of one table read, a
    /// name or an identifier found by equality, as its column keeps it
    /// (`schema` names the columns and the indexes). The caller reads each
    /// record as it reads any.
    ///
    /// # Errors
    ///
    /// When it cannot be read, or an entry fails its tag.
    fn query(&self, query: &Query) -> Result<Vec<u128>, PersistError>;

    /// One statement's Xmip Storage: every operation asked through it goes
    /// to one Storage node, however many it is (the owner, 2026-10-03:
    /// *writing chunk 1 to n should be regarded as one statement, one call
    /// against one Storage node*, and the Publication and its Journeys with
    /// them). `None` where every operation already reaches one storage, as
    /// on the embedded Storage node. Take it through [`statement`].
    fn pinned(&self) -> Option<Arc<dyn XmipStorage>> {
        None
    }
}
